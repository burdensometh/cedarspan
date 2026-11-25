use super::Engine;
use crate::family::Rows;
use crate::family::table::Run;
use crate::version::TableRef;
use crate::{Error, FamilyId, Result, Seq};
use std::fs::File;
use std::sync::Arc;

pub const MAX_RUN_PAGE: usize = 32;

#[derive(Debug)]
pub struct RunInfo {
    pub descriptor: TableRef,
    pub first_key: Vec<u8>,
    pub last_key: Vec<u8>,
}

#[derive(Debug)]
pub struct InventoryPage {
    pub family: FamilyId,
    pub generation: u64,
    pub frontier: Seq,
    pub examined_bytes: u64,
    pub more: bool,
    pub runs: Vec<RunInfo>,
}

type Candidate = (TableRef, Arc<Rows>, Option<File>);

struct InventoryCapture {
    family: FamilyId,
    generation: u64,
    frontier: Seq,
    more: bool,
    candidates: Vec<Candidate>,
}

impl InventoryCapture {
    fn finish(self) -> Result<InventoryPage> {
        let mut examined_bytes = 0;
        let mut runs = Vec::with_capacity(self.candidates.len());
        for (descriptor, expected, file) in self.candidates {
            if let Some(file) = file {
                Run::verify_handle(file, self.family, &descriptor, &expected)?;
                examined_bytes += descriptor.bytes;
            }
            let first_key = expected.first_key_value().expect("published run is nonempty").0.clone();
            let last_key = expected.last_key_value().expect("published run is nonempty").0.clone();
            runs.push(RunInfo { descriptor, first_key, last_key });
        }
        Ok(InventoryPage {
            family: self.family,
            generation: self.generation,
            frontier: self.frontier,
            examined_bytes,
            more: self.more,
            runs,
        })
    }
}

impl Engine {
    fn capture_inventory(&self, name: &str, after: u64, limit: usize, verify: bool) -> Result<InventoryCapture> {
        if !(1..=MAX_RUN_PAGE).contains(&limit) {
            return Err(Error::Invalid("run inventory limit out of range".into()));
        }
        let _maintenance = verify.then(|| self.maintenance.lock().unwrap());
        let state = self.state.read().unwrap();
        let id = state.family_id(name)?;
        let family = &state.families[&id];
        let start = family.runs.partition_point(|run| run.descriptor.number <= after);
        let end = (start + limit).min(family.runs.len());
        let mut candidates = Vec::with_capacity(end - start);
        let root = self.root.join("tables");
        for run in &family.runs[start..end] {
            let descriptor = run.descriptor.clone();
            let file = if verify {
                let path = root.join(descriptor.filename(id));
                Some(File::open(&path).map_err(|error| {
                    if error.kind() == std::io::ErrorKind::NotFound {
                        Error::Corrupt(format!("published run is missing: {}", path.display()))
                    } else {
                        Error::Io(error)
                    }
                })?)
            } else {
                None
            };
            candidates.push((descriptor, run.rows.clone(), file));
        }
        Ok(InventoryCapture {
            family: id,
            generation: state.manifest.generation,
            frontier: family.frontier,
            more: end < family.runs.len(),
            candidates,
        })
    }

    pub fn runs(&self, name: &str, after: u64, limit: usize, verify: bool) -> Result<InventoryPage> {
        self.capture_inventory(name, after, limit, verify)?.finish()
    }
}
