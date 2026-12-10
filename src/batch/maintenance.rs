use super::Engine;
use crate::family::Family;
use crate::family::range;
use crate::family::table::{MAX_BYTES, Run};
use crate::recovery::checkpoint::{Capture, Checkpoint};
use crate::recovery::control::Stage;
use crate::version::{MAX_TABLES, disk};
use crate::{Error, FamilyId, Result, Seq};
use std::path::Path;

#[derive(Clone, Copy, Debug)]
pub struct Flush {
    pub family: FamilyId,
    pub through: Seq,
    pub table: Option<u64>,
    pub rows: usize,
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct Compaction {
    pub family: FamilyId,
    pub through: Seq,
    pub table: Option<u64>,
    pub retired: usize,
    pub bytes: u64,
}

impl Engine {
    pub fn checkpoint(&self, archive: &Path, name: &str) -> Result<Checkpoint> {
        let capture = {
            let _maintenance = self.maintenance.lock().unwrap();
            let _writer = self.writer.lock().unwrap();
            let _feed = self.feed.lock().unwrap();
            self.ensure_writable()?;
            let state = self.state.read().unwrap();
            Capture::new(&self.root, &state.manifest, &state.segments, state.latest(), &self.quarantine)?
        };
        capture.write(&self.root, archive, name)
    }

    pub fn create_family(&self, name: &str) -> Result<FamilyId> {
        let _owner = self.maintenance.lock().unwrap();
        self.ensure_writable()?;
        let mut manifest = self.state.read().unwrap().manifest.clone();
        let version = manifest.create_family(name)?;
        self.persistence(manifest.publish(&self.root))?;
        let mut state = self.state.write().unwrap();
        state.manifest = manifest;
        state.names.insert(name.to_owned(), version.id);
        state.families.insert(version.id, Family::new(&version, Vec::new()));
        Ok(version.id)
    }

    pub fn flush(&self, name: &str) -> Result<Flush> {
        let _owner = self.maintenance.lock().unwrap();
        self.ensure_writable()?;
        let family_id = self.ensure_family_healthy(name)?;
        let (mut manifest, frozen, number) = {
            let mut state = self.state.write().unwrap();
            let through = state.latest();
            let family = &state.families[&family_id];
            if through == family.frontier {
                return Ok(Flush { family: family_id, through, table: None, rows: 0, bytes: 0 });
            }
            let mut manifest = state.manifest.clone();
            let number = if family.active.is_empty() {
                None
            } else {
                if family.runs.len() >= MAX_TABLES {
                    return Err(Error::Busy(format!("family {name} needs compaction before flush")));
                }
                Some(manifest.allocate_table()?)
            };
            manifest.bump()?;
            let frozen = state.families.get_mut(&family_id).expect("valid family").freeze(through);
            (manifest, frozen, number)
        };
        let dir = self.root.join("tables");
        let run = match number {
            Some(number) => {
                let result = Run::save(&dir, family_id, number, frozen.rows.clone());
                match self.persistence(result) {
                    Ok(run) => {
                        self.control.at(Stage::TableReady);
                        Some(run)
                    }
                    Err(error) => {
                        // A frozen generation remains readable until the next open.
                        self.stop_writes.store(true, std::sync::atomic::Ordering::Release);
                        return Err(error);
                    }
                }
            }
            None => None,
        };
        let version = manifest.families.get_mut(&family_id).expect("valid family");
        version.frontier = frozen.through;
        let bytes = run.as_ref().map_or(0, |run| {
            version.tables.push(run.descriptor.clone());
            run.descriptor.bytes
        });
        self.persistence(manifest.publish(&self.root))?;
        self.control.at(Stage::ManifestSync);
        let mut state = self.state.write().unwrap();
        state.manifest = manifest;
        state.families.get_mut(&family_id).expect("valid family").install_flush(run, frozen.through);
        Ok(Flush { family: family_id, through: frozen.through, table: number, rows: frozen.rows.len(), bytes })
    }

    pub fn compact(&self, name: &str) -> Result<Compaction> {
        let _owner = self.maintenance.lock().unwrap();
        self.ensure_writable()?;
        let id = self.ensure_family_healthy(name)?;
        let (mut manifest, through, runs) = {
            let state = self.state.read().unwrap();
            let family = &state.families[&id];
            (state.manifest.clone(), family.frontier, family.runs.clone())
        };
        if runs.len() < 2 {
            return Ok(Compaction { family: id, through, table: None, retired: 0, bytes: 0 });
        }
        let number = manifest.allocate_table()?;
        manifest.bump()?;
        let rows = range::consolidate(runs.iter().map(|run| run.rows.as_ref()), MAX_BYTES)?;
        let dir = self.root.join("tables");
        let run = self.persistence(Run::save(&dir, id, number, rows.into()))?;
        self.control.at(Stage::TableReady);
        let bytes = run.descriptor.bytes;
        let version = manifest.families.get_mut(&id).expect("valid family");
        let retired = version.tables.iter().map(|table| table.filename(id)).collect::<Vec<_>>();
        version.tables = vec![run.descriptor.clone()];
        self.persistence(manifest.publish(&self.root))?;
        self.control.at(Stage::ManifestSync);
        {
            let mut state = self.state.write().unwrap();
            state.manifest = manifest;
            state.families.get_mut(&id).expect("valid family").install_compaction(run);
        }
        let retired = self.persistence(disk::retire(&dir, retired))?;
        Ok(Compaction { family: id, through, table: Some(number), retired, bytes })
    }
}
