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

pub fn consolidate<'a>(sources: impl IntoIterator<Item = &'a Rows>, max_bytes: usize) -> Result<Rows> {
    let mut rows = Rows::new();
    let mut bytes = 36;
    for (key, cell) in Merge::new(sources, &Range::default()) {
        bytes += cell.cost(key.len());
        if bytes > max_bytes {
            return Err(Error::Limit("compacted run exceeds maximum size".into()));
        }
        rows.insert(key.clone(), cell.clone());
    }
    Ok(rows)
}
