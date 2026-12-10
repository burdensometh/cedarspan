pub mod range;
pub mod table;

use self::range::{Page, Range};
use self::table::Run;
use crate::version::FamilyVersion;
use crate::{FamilyId, Result, Seq};
use std::collections::BTreeMap;
use std::sync::Arc;

pub type Rows = BTreeMap<Vec<u8>, Cell>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cell {
    pub seq: Seq,
    pub value: Option<Vec<u8>>,
}

impl Cell {
    pub fn cost(&self, key_length: usize) -> usize {
        24 + key_length + self.value.as_ref().map_or(0, Vec::len)
    }
}

#[derive(Clone, Debug)]
pub struct Frozen {
    pub through: Seq,
    pub rows: Arc<Rows>,
    pub bytes: usize,
}

#[derive(Debug)]
pub struct Family {
    pub id: FamilyId,
    pub frontier: Seq,
    pub active: Arc<Rows>,
    pub active_bytes: usize,
    pub frozen: Option<Frozen>,
    pub runs: Vec<Run>,
}

impl Family {
    pub fn new(version: &FamilyVersion, runs: Vec<Run>) -> Self {
        Self {
            id: version.id,
            frontier: version.frontier,
            active: Arc::new(Rows::new()),
            active_bytes: 0,
            frozen: None,
            runs,
        }
    }

    pub fn active_cost(&self, key: &[u8]) -> usize {
        self.active.get(key).map_or(0, |old| old.cost(key.len()))
    }

    pub fn apply(&mut self, rows: Rows) {
        let active = Arc::make_mut(&mut self.active);
        for (key, cell) in rows {
            let key_length = key.len();
            self.active_bytes += cell.cost(key_length);
            if let Some(old) = active.insert(key, cell) {
                self.active_bytes -= old.cost(key_length);
            }
        }
    }

    pub fn freeze(&mut self, through: Seq) -> Frozen {
        let frozen = Frozen {
            through,
            rows: std::mem::take(&mut self.active),
            bytes: std::mem::take(&mut self.active_bytes),
        };
        self.frozen = Some(frozen.clone());
        frozen
    }

    pub fn install_flush(&mut self, run: Option<Run>, through: Seq) {
        self.frozen = None;
        self.frontier = through;
        if let Some(run) = run {
            self.runs.push(run);
        }
    }

    pub fn install_compaction(&mut self, runs: Vec<Run>) {
        self.runs = runs;
    }

    pub fn get(&self, key: &[u8]) -> Option<&Cell> {
        if let Some(cell) = self.active.get(key) {
            return Some(cell);
        }
        if let Some(cell) = self.frozen.as_ref().and_then(|frozen| frozen.rows.get(key)) {
            return Some(cell);
        }
        self.runs.iter().rev().find_map(|run| run.rows.get(key))
    }

    pub fn snapshot(&self) -> FamilyView {
        FamilyView {
            active: self.active.clone(),
            frozen: self.frozen.as_ref().map(|frozen| frozen.rows.clone()),
            runs: self.runs.iter().map(|run| run.rows.clone()).collect(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct FamilyView {
    active: Arc<Rows>,
    frozen: Option<Arc<Rows>>,
    runs: Vec<Arc<Rows>>,
}

impl FamilyView {
    fn sources(&self) -> impl Iterator<Item = &Rows> {
        std::iter::once(self.active.as_ref())
            .chain(self.frozen.as_deref())
            .chain(self.runs.iter().rev().map(Arc::as_ref))
    }

    pub fn get(&self, key: &[u8]) -> Option<Cell> {
        self.sources().find_map(|rows| rows.get(key)).cloned()
    }

    pub fn scan(&self, range: &Range, limit: usize) -> Result<Page> {
        range::scan(self.sources(), range, limit)
    }
}
