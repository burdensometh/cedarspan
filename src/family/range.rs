use super::{Cell, Rows};
use crate::batch::model::MAX_KEY;
use crate::{Error, Result, Seq};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::iter::Peekable;
use std::ops::Bound;

pub const MAX_PAGE: usize = 4096;
const PAGE_BYTES: usize = 512 * 1024;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Direction {
    #[default]
    Forward,
    Reverse,
}

#[derive(Clone, Debug, Default)]
pub struct Range {
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub after: Option<Vec<u8>>,
    pub direction: Direction,
}

impl Range {
    pub fn validate(&self) -> Result<()> {
        if self.lower.iter().chain(&self.upper).chain(&self.after).any(|key| key.len() > MAX_KEY) {
            return Err(Error::Limit("range boundary exceeds key limit".into()));
        }
        if let (Some(lower), Some(upper)) = (&self.lower, &self.upper) {
            if lower > upper {
                return Err(Error::Invalid("range lower bound exceeds upper bound".into()));
            }
        }
        if let Some(after) = &self.after {
            if self.lower.as_ref().is_some_and(|low| after < low)
                || self.upper.as_ref().is_some_and(|high| after >= high)
            {
                return Err(Error::Invalid("cursor outside scan bounds".into()));
            }
        }
        Ok(())
    }

    fn bounds(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        let lower = self.lower.as_deref().map_or(Bound::Unbounded, Bound::Included);
        let upper = self.upper.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
        match (self.direction, self.after.as_deref()) {
            (Direction::Forward, Some(after)) => (Bound::Excluded(after), upper),
            (Direction::Reverse, Some(after)) => (lower, Bound::Excluded(after)),
            (_, None) => (lower, upper),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub seq: Seq,
}

#[derive(Debug)]
pub struct Page {
    pub rows: Vec<Row>,
    pub more: bool,
    pub examined: usize,
}

type Entry<'a> = (&'a Vec<u8>, &'a Cell);
type Stream<'a> = Peekable<Box<dyn Iterator<Item = Entry<'a>> + 'a>>;

#[derive(PartialEq, Eq)]
struct Head<'a> {
    key: &'a [u8],
    stream: usize,
    direction: Direction,
}

impl Ord for Head<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        let keys = match self.direction {
            Direction::Forward => other.key.cmp(self.key),
            Direction::Reverse => self.key.cmp(other.key),
        };
        keys.then_with(|| self.stream.cmp(&other.stream))
    }
}

impl PartialOrd for Head<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

struct Merge<'a> {
    streams: Vec<Stream<'a>>,
    heads: BinaryHeap<Head<'a>>,
    direction: Direction,
    examined: usize,
}

impl<'a> Merge<'a> {
    fn new(sources: impl IntoIterator<Item = &'a Rows>, range: &Range) -> Self {
        let mut streams: Vec<Stream<'a>> = Vec::new();
        for rows in sources {
            let entries = rows.range::<[u8], _>(range.bounds());
            let stream: Box<dyn Iterator<Item = Entry<'a>> + 'a> = match range.direction {
                Direction::Forward => Box::new(entries),
                Direction::Reverse => Box::new(entries.rev()),
            };
            streams.push(stream.peekable());
        }
        let mut merge = Self {
            streams,
            heads: BinaryHeap::new(),
            direction: range.direction,
            examined: 0,
        };
        for index in 0..merge.streams.len() {
            merge.push(index);
        }
        merge
    }

    fn push(&mut self, stream: usize) {
        if let Some(entry) = self.streams[stream].peek() {
            self.heads.push(Head { key: entry.0.as_slice(), stream, direction: self.direction });
        }
    }

    fn take(&mut self, head: Head<'a>) -> Entry<'a> {
        let entry = self.streams[head.stream].next().expect("heap head was peeked");
        self.examined += 1;
        self.push(head.stream);
        entry
    }
}

impl<'a> Iterator for Merge<'a> {
    type Item = Entry<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let head = self.heads.pop()?;
        let mut chosen = self.take(head);
        while self.heads.peek().is_some_and(|head| head.key == chosen.0.as_slice()) {
            let head = self.heads.pop().unwrap();
            let candidate = self.take(head);
            if candidate.1.seq > chosen.1.seq {
                chosen = candidate;
            }
        }
        Some(chosen)
    }
}

pub fn scan<'a>(sources: impl IntoIterator<Item = &'a Rows>, range: &Range, limit: usize) -> Result<Page> {
    range.validate()?;
    if limit == 0 || limit > MAX_PAGE {
        return Err(Error::Invalid("scan limit out of range".into()));
    }
    let mut merge = Merge::new(sources, range);
    let mut rows = Vec::new();
    let mut bytes = 0;
    let mut more = false;
    for (key, cell) in merge.by_ref() {
        let Some(value) = &cell.value else {
            continue;
        };
        let size = key.len() + value.len() + 16;
        if rows.len() == limit || bytes + size > PAGE_BYTES {
            more = true;
            break;
        }
        bytes += size;
        rows.push(Row { key: key.clone(), value: value.clone(), seq: cell.seq });
    }
    Ok(Page { rows, more, examined: merge.examined })
}

/// Merge the sources keeping the latest revision of every key, then partition the
/// ordered rows into chunks that each fit one physical sorted table.
///
/// A key is emitted exactly once and always lands in a single chunk, so hot-key
/// overwrites and tombstones can never be split across table boundaries. Chunk
/// boundaries fall only between distinct keys, which keeps every table's key
/// space disjoint and strictly ordered.
pub fn consolidate_split<'a>(
    sources: impl IntoIterator<Item = &'a Rows>,
    max_bytes: usize,
    max_rows: usize,
) -> Result<Vec<Rows>> {
    let mut chunks = Vec::new();
    let mut current = Rows::new();
    let mut bytes = 36;
    for (key, cell) in Merge::new(sources, &Range::default()) {
        let cost = cell.cost(key.len());
        // Close the current chunk before inserting when either budget would be
        // exceeded. A single row is always smaller than the table limits because
        // keys and values are bounded at the protocol level.
        if (!current.is_empty())
            && (current.len() >= max_rows || bytes + cost > max_bytes)
        {
            chunks.push(std::mem::take(&mut current));
            bytes = 36;
        }
        bytes += cost;
        if bytes > max_bytes {
            return Err(Error::Limit("compacted row exceeds the sorted table size limit".into()));
        }
        current.insert(key.clone(), cell.clone());
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    Ok(chunks)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::family::Cell;

    fn cell(seq: Seq, value: Option<&[u8]>) -> Cell {
        Cell { seq, value: value.map(<[u8]>::to_vec) }
    }

    fn rows(entries: Vec<(&[u8], Cell)>) -> Rows {
        entries.into_iter().map(|(key, cell)| (key.to_vec(), cell)).collect()
    }

    #[test]
    fn split_partitions_into_table_sized_chunks() {
        let first = rows(vec![
            (b"a", cell(1, Some(b"v1"))),
            (b"b", cell(2, Some(b"v2"))),
            (b"c", cell(3, Some(b"v3"))),
        ]);
        let second = rows(vec![
            (b"b", cell(4, Some(b"new"))),
            (b"d", cell(5, Some(b"v5"))),
        ]);
        // Row costs: a=27, b=28 ("new"), c=27, d=27; envelope overhead is 36.
        // A budget of 100 holds a+b (36+27+28 = 91) but not a third row, so the
        // merge splits into two two-row chunks.
        let chunks = consolidate_split([&first, &second], 100, MAX_ROWS_TEST).unwrap();
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].keys().cloned().collect::<Vec<_>>(), vec![b"a".to_vec(), b"b".to_vec()]);
        assert_eq!(chunks[1].keys().cloned().collect::<Vec<_>>(), vec![b"c".to_vec(), b"d".to_vec()]);
        // The later revision of the hot key is the one retained, in its single chunk.
        assert_eq!(chunks[0].get(b"b".as_slice()).unwrap(), &cell(4, Some(b"new")));
    }

    #[test]
    fn split_keeps_latest_revision_and_tombstone() {
        let first = rows(vec![
            (b"hot", cell(1, Some(b"old"))),
            (b"gone", cell(2, Some(b"x"))),
        ]);
        let second = rows(vec![
            (b"hot", cell(7, Some(b"new"))),
            (b"gone", cell(8, None)),
        ]);
        let chunks = consolidate_split([&first, &second], MAX_BYTES_TEST, MAX_ROWS_TEST).unwrap();
        assert_eq!(chunks.len(), 1);
        let merged = &chunks[0];
        assert_eq!(merged.get(b"hot".as_slice()).unwrap(), &cell(7, Some(b"new")));
        let tombstone = merged.get(b"gone".as_slice()).unwrap();
        assert_eq!(tombstone.seq, 8);
        assert!(tombstone.value.is_none());
        assert_eq!(merged.len(), 2);
    }

    #[test]
    fn split_never_duplicates_a_key_across_chunks() {
        let mut source = Rows::new();
        for index in 0..12u8 {
            source.insert(vec![index], cell(index as Seq + 1, Some(b"v")));
        }
        let chunks = consolidate_split([&source], 36 + 5 * 26, 1_000_000).unwrap();
        assert!(chunks.len() >= 2);
        let mut seen = std::collections::BTreeSet::new();
        for chunk in &chunks {
            for key in chunk.keys() {
                assert!(seen.insert(key.clone()), "key {key:?} appeared in two chunks");
            }
        }
        assert_eq!(seen.len(), 12);
        // Chunks stay ordered and disjoint: last key of one < first key of next.
        for pair in chunks.windows(2) {
            let left_last = pair[0].last_key_value().unwrap().0;
            let right_first = pair[1].first_key_value().unwrap().0;
            assert!(left_last < right_first);
        }
    }

    #[test]
    fn split_respects_row_budget() {
        let entries: Vec<(Vec<u8>, Cell)> = (0..7u8)
            .map(|i| (vec![i], cell(i as Seq + 1, Some(b"v"))))
            .collect();
        let source: Rows = entries.into_iter().collect();
        let chunks = consolidate_split([&source], usize::MAX, 3).unwrap();
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks.iter().map(|chunk| chunk.len()).collect::<Vec<_>>(), vec![3, 3, 1]);
    }

    #[test]
    fn split_empty_input_produces_no_tables() {
        let empty = Rows::new();
        assert!(consolidate_split([&empty], MAX_BYTES_TEST, MAX_ROWS_TEST).unwrap().is_empty());
    }

    const MAX_BYTES_TEST: usize = 128 * 1024 * 1024;
    const MAX_ROWS_TEST: usize = 1_000_000;
}
