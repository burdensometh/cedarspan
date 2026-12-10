pub mod model;
mod inventory;
mod maintenance;
mod subscriptions;
pub mod worker;

use self::model::{Change, Commit, MAX_KEY, Receipt, Request, Test};
use crate::family::range::{Page, Range};
use crate::family::{Cell, Family, FamilyView, Rows};
use crate::feed::Book;
use crate::recovery::control::Control;
use crate::recovery::quarantine::Quarantine;
use crate::recovery::{self, Owner, Report};
use crate::version::Manifest;
use crate::wal::{self, SegmentInfo, Wal};
use crate::{Error, FamilyId, Result, Seq};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::Duration;

pub use maintenance::{Compaction, Flush};
pub use inventory::{InventoryPage, RunInfo};
pub use subscriptions::SubscriptionStatus;

pub const DEFAULT_ACTIVE_BYTES: usize = 16 * 1024 * 1024;
const MIN_ACTIVE_BYTES: usize = model::MAX_BATCH_BYTES + 32 * model::MAX_OPERATIONS;
const MAX_ACTIVE_BYTES: usize = 64 * 1024 * 1024;

pub struct Options {
    pub segment_bytes: u64,
    pub active_bytes: usize,
    pub control: Control,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            segment_bytes: wal::DEFAULT_SEGMENT_BYTES,
            active_bytes: DEFAULT_ACTIVE_BYTES,
            control: Control::default(),
        }
    }
}

struct State {
    manifest: Manifest,
    names: BTreeMap<String, FamilyId>,
    families: BTreeMap<FamilyId, Family>,
    history: Vec<Arc<Commit>>,
    requests: BTreeMap<String, Arc<Commit>>,
    segments: Vec<SegmentInfo>,
}

impl State {
    fn latest(&self) -> Seq {
        self.history.last().map_or(0, |commit| commit.seq)
    }

    fn family_id(&self, name: &str) -> Result<FamilyId> {
        self.names.get(name).copied().ok_or_else(|| Error::Missing(format!("no column family {name}")))
    }

    fn family_name(&self, id: FamilyId) -> &str {
        &self.manifest.families[&id].name
    }

    /// Rejects any batch that touches a quarantined family. The check runs
    /// before any state is staged so a mixed-family batch cannot modify a
    /// healthy family when one of its families is unsafe.
    fn ensure_request_healthy(&self, request: &Request, quarantine: &Quarantine) -> Result<()> {
        let mut referenced: Vec<FamilyId> = Vec::new();
        for condition in &request.checks {
            referenced.push(self.family_id(&condition.family)?);
        }
        for write in &request.writes {
            referenced.push(self.family_id(&write.family)?);
        }
        if let Some(id) = quarantine.contains_any(&referenced) {
            return Err(Error::Quarantined(format!(
                "column family {} is quarantined and cannot serve this batch", self.family_name(id)
            )));
        }
        Ok(())
    }

    fn commit_for(&self, request: Request, active_limit: usize) -> Result<Staged> {
        for condition in &request.checks {
            let family = &self.families[&self.family_id(&condition.family)?];
            let current = family.get(&condition.key);
            let satisfied = match &condition.test {
                Test::Missing => current.and_then(|cell| cell.value.as_ref()).is_none(),
                Test::Value(expected) => current.and_then(|cell| cell.value.as_ref()) == Some(expected),
                Test::Revision(expected) => current.is_some_and(|cell| cell.seq == *expected),
            };
            if !satisfied {
                return Err(Error::Conflict(format!("condition failed in family {}", condition.family)));
            }
        }
        let seq = self.latest().checked_add(1)
            .ok_or_else(|| Error::Limit("commit sequence exhausted".into()))?;
        let mut changes = Vec::with_capacity(request.writes.len());
        let mut rows: BTreeMap<FamilyId, Rows> = BTreeMap::new();
        for write in &request.writes {
            let id = self.family_id(&write.family)?;
            rows.entry(id).or_default().insert(write.key.clone(), Cell { seq, value: write.value.clone() });
            changes.push(Change { family: id, key: write.key.clone(), value: write.value.clone() });
        }
        for (id, entries) in &rows {
            let family = &self.families[id];
            let added = entries.keys().filter(|key| !family.active.contains_key(key.as_slice())).count();
            let bytes = entries.iter().fold(family.active_bytes, |bytes, (key, cell)| {
                bytes - family.active_cost(key) + cell.cost(key.len())
            });
            let frozen_rows = family.frozen.as_ref().map_or(0, |frozen| frozen.rows.len());
            let frozen_bytes = family.frozen.as_ref().map_or(0, |frozen| frozen.bytes);
            if family.active.len() + added + frozen_rows > crate::family::table::MAX_ROWS
                || bytes + frozen_bytes + 36 > crate::family::table::MAX_BYTES
            {
                return Err(Error::Busy(format!(
                    "pending generations exceed run limits for {}", self.manifest.families[id].name
                )));
            }
            if bytes > active_limit {
                return Err(Error::Busy(format!(
                    "active column family {} requires a flush", self.manifest.families[id].name
                )));
            }
        }
        Ok(Staged { commit: Commit { seq, request, changes }, rows })
    }
}

struct Staged {
    commit: Commit,
    rows: BTreeMap<FamilyId, Rows>,
}

#[derive(Clone, Debug)]
pub struct View {
    pub seq: Seq,
    families: BTreeMap<String, FamilyView>,
    ids: BTreeMap<String, FamilyId>,
    quarantine: Quarantine,
}

impl View {
    fn family(&self, name: &str) -> Result<&FamilyView> {
        self.families.get(name).ok_or_else(|| Error::Missing(format!("no column family {name} in view")))
    }

    /// Fails closed for a quarantined family, even on a view pinned before
    /// the quarantine happened: the quarantine state is shared live rather
    /// than copied into the snapshot.
    fn ensure_family_readable(&self, family: &str) -> Result<()> {
        if let Some(id) = self.ids.get(family).copied() {
            if let Some(reason) = self.quarantine.reason(id) {
                return Err(Error::Quarantined(format!(
                    "column family {family} is quarantined: {reason}"
                )));
            }
        }
        Ok(())
    }

    pub fn get(&self, family: &str, key: &[u8]) -> Result<Option<Cell>> {
        if key.len() > MAX_KEY {
            return Err(Error::Limit("key too long".into()));
        }
        self.ensure_family_readable(family)?;
        Ok(self.family(family)?.get(key))
    }

    pub fn scan(&self, family: &str, range: &Range, limit: usize) -> Result<Page> {
        self.ensure_family_readable(family)?;
        self.family(family)?.scan(range, limit)
    }

    pub fn families(&self) -> impl Iterator<Item = &str> {
        self.families.keys().map(String::as_str)
    }
}

#[derive(Debug)]
pub struct FamilyStatus {
    pub id: FamilyId,
    pub name: String,
    pub frontier: Seq,
    pub active_rows: usize,
    pub active_bytes: usize,
    pub frozen_rows: usize,
    pub frozen_bytes: usize,
    pub frozen_through: Option<Seq>,
    pub tables: usize,
    pub table_bytes: u64,
    pub quarantined: Option<String>,
}

#[derive(Debug)]
pub struct Status {
    pub latest: Seq,
    pub generation: u64,
    pub writable: bool,
    pub families: Vec<FamilyStatus>,
    pub segments: Vec<SegmentInfo>,
    pub recovery: Report,
}

pub struct Engine {
    root: PathBuf,
    _owner: Owner,
    state: RwLock<State>,
    writer: Mutex<Wal>,
    maintenance: Mutex<()>,
    feed: Mutex<Book>,
    stop_writes: AtomicBool,
    visible: Mutex<Seq>,
    advanced: Condvar,
    active_limit: usize,
    report: Report,
    pub control: Control,
    quarantine: Quarantine,
}

impl Engine {
    pub fn open(root: impl AsRef<Path>, options: Options) -> Result<Self> {
        if !(wal::MIN_SEGMENT_BYTES..=wal::MAX_SEGMENT_BYTES).contains(&options.segment_bytes) {
            return Err(Error::Invalid("segment byte budget out of range".into()));
        }
        if !(MIN_ACTIVE_BYTES..=MAX_ACTIVE_BYTES).contains(&options.active_bytes) {
            return Err(Error::Invalid("active family byte budget out of range".into()));
        }
        let root = recovery::canonical_root(root.as_ref())?;
        let opened = recovery::open(&root, options.segment_bytes)?;
        let names = opened.manifest.families.values().map(|family| {
            (family.name.clone(), family.id)
        }).collect();
        let segments = opened.wal.segments().to_vec();
        let quarantine = opened.quarantine.clone();
        let state = State {
            manifest: opened.manifest,
            names,
            families: opened.families,
            history: opened.history,
            requests: opened.requests,
            segments,
        };
        let feed = Book::new(&root, opened.catalog);
        Ok(Self {
            root,
            _owner: opened.owner,
            visible: Mutex::new(state.latest()),
            advanced: Condvar::new(),
            state: RwLock::new(state),
            writer: Mutex::new(opened.wal),
            maintenance: Mutex::new(()),
            feed: Mutex::new(feed),
            stop_writes: AtomicBool::new(false),
            active_limit: options.active_bytes,
            report: opened.report,
            control: options.control,
            quarantine,
        })
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.stop_writes.load(Ordering::Acquire) {
            return Err(Error::Stopped);
        }
        Ok(())
    }

    fn persistence<T>(&self, result: Result<T>) -> Result<T> {
        if matches!(result, Err(Error::Io(_) | Error::Corrupt(_))) {
            let _visible = self.visible.lock().unwrap();
            self.stop_writes.store(true, Ordering::Release);
            self.advanced.notify_all();
        }
        result
    }

    /// Marks a family quarantined and makes the decision durable. The
    /// in-memory state is updated first so the family stops serving even if
    /// the marker cannot be written; in that case the global write stop is
    /// armed as a fail-safe and the marker's persistence error is returned.
    pub(crate) fn quarantine_family(&self, family: FamilyId, reason: &str) -> Result<()> {
        if !self.quarantine.mark(family, reason) {
            return Ok(());
        }
        if let Err(error) = recovery::quarantine::Marker::save(&self.root, &self.quarantine.snapshot()) {
            self.stop_writes.store(true, Ordering::Release);
            self.advanced.notify_all();
            return Err(error);
        }
        Ok(())
    }

    /// Read-side guard used by maintenance and inventory entry points.
    pub(crate) fn ensure_family_healthy(&self, name: &str) -> Result<FamilyId> {
        let (id, family_name) = {
            let state = self.state.read().unwrap();
            let id = state.family_id(name)?;
            (id, state.manifest.families[&id].name.clone())
        };
        if let Some(reason) = self.quarantine.reason(id) {
            return Err(Error::Quarantined(format!(
                "column family {family_name} is quarantined: {reason}"
            )));
        }
        Ok(id)
    }

    pub fn quarantined(&self) -> Vec<(FamilyId, String)> {
        self.quarantine.snapshot().into_iter().collect()
    }

    pub fn commit(&self, request: Request) -> Result<Receipt> {
        request.validate()?;
        let mut writer = self.writer.lock().unwrap();
        self.ensure_writable()?;
        let staged = {
            let state = self.state.read().unwrap();
            // The quarantine gate runs before duplicate handling and before
            // any staging: a batch touching a failed family is rejected in
            // full, so a healthy family in the same batch is never modified.
            state.ensure_request_healthy(&request, &self.quarantine)?;
            if let Some(existing) = request.token.as_ref().and_then(|token| state.requests.get(token)) {
                if existing.request != request {
                    return Err(Error::Conflict("request token was used with a different batch".into()));
                }
                return Ok(Receipt {
                    seq: existing.seq,
                    duplicate: true,
                    mutations: existing.changes.len(),
                });
            }
            state.commit_for(request, self.active_limit)?
        };
        self.persistence(writer.append(&staged.commit, &self.control))?;
        let commit = Arc::new(staged.commit);
        let mut state = self.state.write().unwrap();
        for (id, rows) in staged.rows {
            state.families.get_mut(&id).expect("family is append-only").apply(rows);
        }
        state.segments = writer.segments().to_vec();
        if let Some(token) = &commit.request.token {
            state.requests.insert(token.clone(), commit.clone());
        }
        state.history.push(commit.clone());
        drop(state);
        let mut visible = self.visible.lock().unwrap();
        *visible = commit.seq;
        self.advanced.notify_all();
        Ok(Receipt { seq: commit.seq, duplicate: false, mutations: commit.changes.len() })
    }

    pub fn view(&self) -> View {
        let state = self.state.read().unwrap();
        let families = state.names.iter().map(|(name, id)| {
            (name.clone(), state.families[id].snapshot())
        }).collect();
        let ids = state.names.iter().map(|(name, id)| (name.clone(), *id)).collect();
        View { seq: state.latest(), families, ids, quarantine: self.quarantine.clone() }
    }

    pub fn wait_after(&self, after: Seq, timeout: Duration) -> Result<Seq> {
        if timeout > Duration::from_secs(30) {
            return Err(Error::Invalid("wait timeout exceeds 30 seconds".into()));
        }
        let visible = self.visible.lock().unwrap();
        let (visible, _) = self.advanced.wait_timeout_while(visible, timeout, |seq| {
            *seq <= after && !self.stop_writes.load(Ordering::Acquire)
        }).unwrap();
        if *visible <= after {
            self.ensure_writable()?;
        }
        Ok(*visible)
    }

    pub fn status(&self) -> Status {
        let state = self.state.read().unwrap();
        let families = state.manifest.families.values().map(|version| {
            let family = &state.families[&version.id];
            FamilyStatus {
                id: version.id,
                name: version.name.clone(),
                frontier: family.frontier,
                active_rows: family.active.len(),
                active_bytes: family.active_bytes,
                frozen_rows: family.frozen.as_ref().map_or(0, |frozen| frozen.rows.len()),
                frozen_bytes: family.frozen.as_ref().map_or(0, |frozen| frozen.bytes),
                frozen_through: family.frozen.as_ref().map(|frozen| frozen.through),
                tables: version.tables.len(),
                table_bytes: version.tables.iter().map(|table| table.bytes).sum(),
                quarantined: self.quarantine.reason(version.id),
            }
        }).collect();
        Status {
            latest: state.latest(),
            generation: state.manifest.generation,
            writable: !self.stop_writes.load(Ordering::Acquire),
            families,
            segments: state.segments.clone(),
            recovery: self.report.clone(),
        }
    }
}
