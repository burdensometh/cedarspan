//! Durable, resumable multi-family handoffs for new consumers.
//!
//! A handoff identity pins one commit position `base` across a fixed set of
//! column families. The snapshot is the exact projection of those families at
//! `base`; it is rebuilt from the retained WAL after a service restart, so
//! later flushes, compactions and retirements cannot change it. Snapshot pages
//! are cursor based and repeatable, so a page reply lost on a broken connection
//! is simply requested again with the same cursor.
//!
//! The tail delivers every complete commit after `base` that touches a selected
//! family. A matching commit is always delivered as one whole batch (including
//! mutations in other families), with a durable pending offer and
//! acknowledgement, mirroring the subscription feed.

use crate::batch::model::Commit;
use crate::family::{Cell, Rows};
use crate::feed::{Confirmation, Delivery};
use crate::version::{disk, validate_name};
use crate::wal::codec::{Decoder, Encoder, envelope, open_envelope};
use crate::{Error, FamilyId, Result, Seq};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const FILE: &str = "HANDOFFS";
const MAGIC: [u8; 8] = *b"CEDHOF01";
const MAX_CATALOG: usize = 4 * 1024 * 1024;
pub const MAX_HANDOFFS: usize = 256;
pub const MAX_PAGE_ROWS: usize = 4096;
pub const MAX_TAIL: usize = 64;
const INSPECT_LIMIT: usize = 4096;
const DELIVERY_BYTES: usize = 512 * 1024;
/// Soft budget on the raw key/value bytes carried by one snapshot page. A
/// single oversized row is still returned whole; the protocol line limit is
/// the hard bound and the largest legal row encodes to well under 2 MiB.
const PAGE_BYTES: usize = 480 * 1024;

fn missing(id: &str) -> Error {
    Error::Missing(format!("no handoff {id}"))
}

fn index_after(cursor: Seq) -> Result<usize> {
    usize::try_from(cursor).map_err(|_| Error::Limit("history index out of range".into()))
}

fn select_commit(history: &[Arc<Commit>], seq: Seq) -> Result<&Arc<Commit>> {
    let position = index_after(seq - 1)?;
    history.get(position).filter(|commit| commit.seq == seq)
        .ok_or_else(|| Error::Corrupt(format!("handoff delivery references missing commit {seq}")))
}

fn commit_cost(commit: &Commit) -> usize {
    96 + commit.request.writes.iter().map(|write| {
        64 + write.family.len() + 2 * (write.key.len() + write.value.as_ref().map_or(0, Vec::len))
    }).sum::<usize>()
}

/// One exported snapshot cell. `value == None` is a tombstone (`revision:!`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HandoffRow {
    pub key: Vec<u8>,
    pub seq: Seq,
    pub value: Option<Vec<u8>>,
}

#[derive(Clone, Debug)]
pub struct HandoffPage {
    pub id: String,
    pub base: Seq,
    pub family: String,
    pub more: bool,
    pub examined: usize,
    pub rows: Vec<HandoffRow>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HandoffReceipt {
    pub base: Seq,
    pub rows: u64,
    pub duplicate: bool,
}

#[derive(Clone, Debug)]
pub struct HandoffInfo {
    pub id: String,
    pub base: Seq,
    pub rows: u64,
    pub complete: bool,
    pub cursor: Seq,
    pub families: Vec<String>,
    pub pending: Option<(u64, Seq, usize)>,
}

/// Immutable projection of the selected families at one pinned sequence.
#[derive(Debug, Default)]
pub struct Snapshot {
    pub families: BTreeMap<FamilyId, Arc<Rows>>,
}

impl Snapshot {
    /// Replay the retained history up to `base` for the selected families.
    /// History is contiguous and ordered by commit sequence.
    pub fn build(history: &[Arc<Commit>], base: Seq, families: &BTreeSet<FamilyId>) -> Self {
        let mut per: BTreeMap<FamilyId, Rows> =
            families.iter().map(|id| (*id, Rows::new())).collect();
        for commit in history {
            if commit.seq > base {
                break;
            }
            for change in &commit.changes {
                if let Some(rows) = per.get_mut(&change.family) {
                    rows.insert(change.key.clone(), Cell {
                        seq: commit.seq,
                        value: change.value.clone(),
                    });
                }
            }
        }
        Self {
            families: per.into_iter().map(|(id, rows)| (id, Arc::new(rows))).collect(),
        }
    }

    pub fn cell_count(&self) -> u64 {
        self.families.values().map(|rows| rows.len() as u64).sum()
    }

    /// One ordered page. `after` is an exclusive key cursor (`None` = start).
    pub fn page(
        &self,
        family: FamilyId,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<(Vec<HandoffRow>, bool, usize)> {
        let rows = self.families.get(&family)
            .ok_or_else(|| Error::Corrupt("handoff snapshot is missing a selected family".into()))?;
        let lower = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut iterator = rows.range::<[u8], _>((lower, Bound::Unbounded));
        let mut out = Vec::new();
        let mut examined = 0usize;
        let mut bytes = 0usize;
        let mut more = false;
        while let Some((key, cell)) = iterator.next() {
            examined += 1;
            let size = key.len() + cell.value.as_ref().map_or(0, Vec::len) + 16;
            // Always emit at least one row so an oversized value cannot stall
            // the cursor; the wire line limit remains the hard ceiling.
            let full = out.len() >= limit
                || (!out.is_empty() && bytes.saturating_add(size) > PAGE_BYTES);
            if full {
                more = true;
                break;
            }
            bytes += size;
            out.push(HandoffRow {
                key: key.clone(),
                seq: cell.seq,
                value: cell.value.clone(),
            });
        }
        Ok((out, more, examined))
    }
}

#[derive(Clone, Debug)]
pub struct TailOffer {
    pub id: u64,
    pub through: Seq,
    pub sequences: Vec<Seq>,
}

impl TailOffer {
    fn encode(&self, out: &mut Encoder) {
        out.u64(self.id);
        out.u64(self.through);
        out.u32(self.sequences.len() as u32);
        for seq in &self.sequences {
            out.u64(*seq);
        }
    }

    fn decode(input: &mut Decoder<'_>, cursor: Seq, last_ack: u64) -> Result<Self> {
        let id = input.u64()?;
        let through = input.u64()?;
        if id <= last_ack || through <= cursor {
            return Err(Error::Corrupt("invalid handoff pending boundary".into()));
        }
        let count = input.count(MAX_TAIL)?;
        if count == 0 {
            return Err(Error::Corrupt("empty handoff delivery".into()));
        }
        let mut sequences = Vec::with_capacity(count);
        let mut previous = cursor;
        for _ in 0..count {
            let seq = input.u64()?;
            if seq <= previous || seq > through {
                return Err(Error::Corrupt("invalid handoff delivery sequence".into()));
            }
            sequences.push(seq);
            previous = seq;
        }
        Ok(Self { id, through, sequences })
    }
}

#[derive(Clone, Debug, Default)]
pub struct TailState {
    /// Acknowledged scan position; the next poll starts after this sequence.
    pub cursor: Seq,
    pub last_ack: u64,
    pub pending: Option<TailOffer>,
}

#[derive(Clone, Debug)]
pub struct HandoffRecord {
    pub id: String,
    pub families: BTreeSet<FamilyId>,
    pub base: Seq,
    pub rows: u64,
    pub complete: bool,
    pub tail: TailState,
}

impl HandoffRecord {
    fn encode(&self, out: &mut Encoder) {
        out.string(&self.id);
        out.u64(self.base);
        out.u64(self.rows);
        out.u8(u8::from(self.complete));
        out.u32(self.families.len() as u32);
        for id in &self.families {
            out.u32(*id);
        }
        out.u64(self.tail.cursor);
        out.u64(self.tail.last_ack);
        match &self.tail.pending {
            Some(offer) => {
                out.u8(1);
                offer.encode(out);
            }
            None => out.u8(0),
        }
    }

    fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        let id = input.string(48)?;
        if !validate_name(&id) {
            return Err(Error::Corrupt("invalid handoff identity".into()));
        }
        let base = input.u64()?;
        let rows = input.u64()?;
        let complete = match input.u8()? {
            0 => false,
            1 => true,
            _ => return Err(Error::Corrupt("invalid handoff complete tag".into())),
        };
        let mut families = BTreeSet::new();
        for _ in 0..input.count(crate::version::MAX_FAMILIES)? {
            let family = input.u32()?;
            if family == 0 || !families.insert(family) {
                return Err(Error::Corrupt("invalid handoff family identity".into()));
            }
        }
        if families.is_empty() {
            return Err(Error::Corrupt("handoff has no selected families".into()));
        }
        let cursor = input.u64()?;
        let last_ack = input.u64()?;
        if cursor < base || last_ack == u64::MAX {
            return Err(Error::Corrupt("invalid handoff tail position".into()));
        }
        let pending = match input.u8()? {
            0 => None,
            1 => Some(TailOffer::decode(input, cursor, last_ack)?),
            _ => return Err(Error::Corrupt("invalid handoff pending tag".into())),
        };
        Ok(Self {
            id,
            families,
            base,
            rows,
            complete,
            tail: TailState { cursor, last_ack, pending },
        })
    }

    fn matches(&self, commit: &Commit) -> bool {
        commit.changes.iter().any(|change| self.families.contains(&change.family))
    }
}

#[derive(Clone, Debug)]
pub struct HandoffCatalog {
    pub next_delivery: u64,
    pub records: BTreeMap<String, HandoffRecord>,
}

impl Default for HandoffCatalog {
    fn default() -> Self {
        Self { next_delivery: 1, records: BTreeMap::new() }
    }
}

impl HandoffCatalog {
    pub fn load(root: &Path) -> Result<Self> {
        let path = root.join(FILE);
        let bytes = match disk::read_file(&path, MAX_CATALOG) {
            Ok(bytes) => bytes,
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            Err(error) => return Err(error),
        };
        let mut input = open_envelope(&bytes, MAGIC)?;
        let next_delivery = input.u64()?;
        if next_delivery == 0 {
            return Err(Error::Corrupt("invalid handoff delivery allocator".into()));
        }
        let count = input.count(MAX_HANDOFFS)?;
        let mut records = BTreeMap::new();
        let mut assigned = BTreeSet::new();
        for _ in 0..count {
            let record = HandoffRecord::decode(&mut input)?;
            for id in std::iter::once(record.tail.last_ack)
                .chain(record.tail.pending.iter().map(|offer| offer.id))
            {
                if id != 0 && (id >= next_delivery || !assigned.insert(id)) {
                    return Err(Error::Corrupt("duplicate or unallocated handoff delivery identity".into()));
                }
            }
            if records.insert(record.id.clone(), record).is_some() {
                return Err(Error::Corrupt("duplicate handoff identity".into()));
            }
        }
        input.end()?;
        Ok(Self { next_delivery, records })
    }

    pub fn save(&self, root: &Path) -> Result<()> {
        let mut out = Encoder::default();
        out.u64(self.next_delivery);
        out.u32(self.records.len() as u32);
        for record in self.records.values() {
            record.encode(&mut out);
        }
        let bytes = envelope(MAGIC, out.finish());
        if bytes.len() > MAX_CATALOG {
            return Err(Error::Limit("handoff catalog is full".into()));
        }
        disk::replace(&root.join(FILE), &bytes)
    }

    fn allocate(&mut self) -> Result<u64> {
        let id = self.next_delivery;
        self.next_delivery = id.checked_add(1)
            .ok_or_else(|| Error::Limit("handoff delivery identities exhausted".into()))?;
        Ok(id)
    }
}

pub struct PlannedPoll {
    pub delivery: Delivery,
    pub catalog: Option<HandoffCatalog>,
}

/// In-memory handoff state: the durable catalog plus cached snapshot
/// projections. Snapshots are derivable from the WAL and are rebuilt after
/// restart on first page request.
pub struct HandoffBook {
    root: PathBuf,
    pub catalog: HandoffCatalog,
    cache: BTreeMap<String, Arc<Snapshot>>,
}

impl HandoffBook {
    pub fn load(root: &Path) -> Result<Self> {
        Ok(Self {
            root: root.to_owned(),
            catalog: HandoffCatalog::load(root)?,
            cache: BTreeMap::new(),
        })
    }

    pub fn publish_catalog(&mut self, catalog: HandoffCatalog) -> Result<()> {
        catalog.save(&self.root)?;
        self.catalog = catalog;
        Ok(())
    }

    pub fn remember_snapshot(&mut self, id: &str, snapshot: Arc<Snapshot>) {
        self.cache.insert(id.to_owned(), snapshot);
    }

    /// Return the cached snapshot for a handoff, rebuilding it from history
    /// when the process restarted (or the cache was otherwise cold).
    pub fn snapshot(&mut self, id: &str, history: &[Arc<Commit>]) -> Result<Arc<Snapshot>> {
        if let Some(snapshot) = self.cache.get(id) {
            return Ok(snapshot.clone());
        }
        let record = self.catalog.records.get(id).ok_or_else(|| missing(id))?;
        let snapshot = Arc::new(Snapshot::build(history, record.base, &record.families));
        self.cache.insert(id.to_owned(), snapshot.clone());
        Ok(snapshot)
    }

    pub fn plan_poll(
        &self,
        id: &str,
        limit: usize,
        history: &[Arc<Commit>],
    ) -> Result<PlannedPoll> {
        if limit == 0 || limit > MAX_TAIL {
            return Err(Error::Invalid("handoff poll limit out of range".into()));
        }
        let record = self.catalog.records.get(id).ok_or_else(|| missing(id))?;
        let observed = history.last().map_or(0, |commit| commit.seq);
        if let Some(offer) = &record.tail.pending {
            let commits = offer.sequences
                .iter()
                .map(|seq| select_commit(history, *seq).cloned())
                .collect::<Result<_>>()?;
            return Ok(PlannedPoll {
                catalog: None,
                delivery: Delivery {
                    id: Some(offer.id),
                    through: offer.through,
                    observed,
                    commits,
                },
            });
        }
        let start = index_after(record.tail.cursor)?;
        let mut commits = Vec::new();
        let mut through = record.tail.cursor;
        let mut bytes = 0;
        for commit in history.iter().skip(start).take(INSPECT_LIMIT) {
            if record.matches(commit) {
                let estimated = commit_cost(commit);
                if !commits.is_empty()
                    && (commits.len() >= limit || bytes + estimated > DELIVERY_BYTES)
                {
                    break;
                }
                commits.push(commit.clone());
                bytes += estimated;
            }
            through = commit.seq;
        }
        if through == record.tail.cursor {
            return Ok(PlannedPoll {
                catalog: None,
                delivery: Delivery { id: None, through, observed, commits },
            });
        }
        let mut catalog = self.catalog.clone();
        let delivery_id = if commits.is_empty() { None } else { Some(catalog.allocate()?) };
        let changed = catalog.records.get_mut(id).expect("catalog clone retains handoff");
        if let Some(delivery_id) = delivery_id {
            changed.tail.pending = Some(TailOffer {
                id: delivery_id,
                through,
                sequences: commits.iter().map(|commit| commit.seq).collect(),
            });
        } else {
            changed.tail.cursor = through;
        }
        Ok(PlannedPoll {
            catalog: Some(catalog),
            delivery: Delivery { id: delivery_id, through, observed, commits },
        })
    }

    pub fn confirm(&mut self, id: &str, delivery: u64) -> Result<Confirmation> {
        if delivery == 0 {
            return Err(Error::Invalid("delivery identity must be positive".into()));
        }
        let record = self.catalog.records.get(id).ok_or_else(|| missing(id))?;
        if record.tail.last_ack == delivery {
            return Ok(Confirmation { cursor: record.tail.cursor, duplicate: true });
        }
        let offer = record.tail.pending.as_ref()
            .filter(|offer| offer.id == delivery)
            .ok_or_else(|| {
                Error::Conflict(format!("delivery {delivery} is not pending for handoff {id}"))
            })?;
        let cursor = offer.through;
        let mut catalog = self.catalog.clone();
        let changed = catalog.records.get_mut(id).expect("catalog clone retains handoff");
        changed.tail.pending = None;
        changed.tail.last_ack = delivery;
        changed.tail.cursor = cursor;
        self.publish_catalog(catalog)?;
        Ok(Confirmation { cursor, duplicate: false })
    }

    pub fn complete(&mut self, id: &str) -> Result<HandoffReceipt> {
        let record = self.catalog.records.get(id).ok_or_else(|| missing(id))?;
        let receipt = HandoffReceipt { base: record.base, rows: record.rows, duplicate: record.complete };
        if !record.complete {
            let mut catalog = self.catalog.clone();
            catalog.records.get_mut(id).expect("catalog clone retains handoff").complete = true;
            self.publish_catalog(catalog)?;
        }
        Ok(receipt)
    }
}

/// Validate the persisted handoff tail against the retained history, used by
/// the recovery audit path if it is ever wired in.
pub fn audit(catalog: &HandoffCatalog, history: &[Arc<Commit>], known: &BTreeSet<FamilyId>) -> Result<()> {
    let latest = history.last().map_or(0, |commit| commit.seq);
    for record in catalog.records.values() {
        if record.base > latest || !record.families.is_subset(known) {
            return Err(Error::Corrupt(format!("handoff {} does not match store history", record.id)));
        }
        let tail = &record.tail;
        if tail.cursor > latest {
            return Err(Error::Corrupt(format!("handoff {} cursor is ahead of commits", record.id)));
        }
        if let Some(offer) = &tail.pending {
            if offer.through > latest || offer.through - tail.cursor > INSPECT_LIMIT as u64 {
                return Err(Error::Corrupt(format!("handoff {} pending window is invalid", record.id)));
            }
            let start = index_after(tail.cursor)?;
            let end = index_after(offer.through)?;
            let window = history.get(start..end)
                .ok_or_else(|| Error::Corrupt("handoff history window missing".into()))?;
            let expected = window.iter()
                .filter(|commit| record.matches(commit))
                .map(|commit| commit.seq)
                .collect::<Vec<_>>();
            if expected != offer.sequences {
                return Err(Error::Corrupt(format!("handoff {} pending delivery no longer matches", record.id)));
            }
        }
    }
    Ok(())
}
