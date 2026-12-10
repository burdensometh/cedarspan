pub mod audit;
pub mod checkpoint;
pub mod control;

use crate::batch::model::{Commit, Prior};
use crate::family::table::Run;
use crate::family::{Cell, Family, Rows};
use crate::feed::{self, catalog::Catalog};
use crate::version::{Manifest, disk, table_filename};
use crate::wal::{Inventory, SegmentInfo, Wal};
use crate::{Error, FamilyId, Result, Seq};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const OWNER: &str = "OWNER";
const LOCK_EX: std::ffi::c_int = 2;
const LOCK_NB: std::ffi::c_int = 4;

unsafe extern "C" {
    fn flock(fd: std::ffi::c_int, operation: std::ffi::c_int) -> std::ffi::c_int;
}

pub struct Owner {
    _file: File,
}

impl Owner {
    pub(crate) fn acquire(root: &Path, initialize: bool) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(initialize)
            .create(initialize)
            .truncate(false)
            .open(root.join(OWNER))?;
        // The file descriptor remains open for the engine's entire lifetime.
        if unsafe { flock(file.as_raw_fd(), LOCK_EX | LOCK_NB) } != 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::WouldBlock {
                return Err(Error::Busy("storage directory already has an owner".into()));
            }
            return Err(error.into());
        }
        Ok(Self { _file: file })
    }
}

#[derive(Clone, Debug, Default)]
pub struct Report {
    pub latest: Seq,
    pub replayed: u64,
    pub covered: u64,
    pub tail_bytes: u64,
    pub removed_files: usize,
    pub segments: Vec<SegmentInfo>,
}

#[derive(Debug)]
pub struct DiskFamily {
    pub id: FamilyId,
    pub name: String,
    pub frontier: Seq,
    pub tables: usize,
    pub table_bytes: u64,
}

#[derive(Debug)]
pub struct Inspection {
    pub report: Report,
    pub generation: u64,
    pub families: Vec<DiskFamily>,
    pub subscriptions: usize,
    pub unreferenced_tables: Vec<String>,
    pub replay: Option<audit::ReplayAudit>,
}

struct Scanned {
    manifest: Manifest,
    families: BTreeMap<FamilyId, Family>,
    catalog: Catalog,
    inventory: Inventory,
    requests: BTreeMap<String, Arc<Commit>>,
    report: Report,
}

fn validate_history(
    manifest: &Manifest,
    history: &[Arc<Commit>],
) -> Result<BTreeMap<String, Arc<Commit>>> {
    let mut requests = BTreeMap::new();
    for commit in history {
        if let Some(token) = &commit.request.token {
            if requests.insert(token.clone(), commit.clone()).is_some() {
                return Err(Error::Corrupt(format!("duplicate request token in WAL at {}", commit.seq)));
            }
        }
        for (write, change) in commit.request.writes.iter().zip(&commit.changes) {
            let family = manifest.families.get(&change.family)
                .ok_or_else(|| Error::Corrupt(format!("unknown family in commit {}", commit.seq)))?;
            if write.family != family.name {
                return Err(Error::Corrupt(format!("family name mismatch in commit {}", commit.seq)));
            }
        }
    }
    Ok(requests)
}

/// Rebuild the before-image of every logged change from the retained history.
///
/// The WAL stores only the mutation stream, so the prior state is derived by
/// walking each family's projection in commit order. This keeps every replayed
/// commit's `prior` identical to what the live engine recorded, regardless of
/// flush or compaction order, and without adding a new durable field that older
/// logs would not carry. A repeated key inside one batch sees the value produced
/// by the earlier mutation, exactly as during commit.
fn reconstruct_priors(commits: &mut [Arc<Commit>]) {
    let mut seen: BTreeMap<(FamilyId, Vec<u8>), Option<Vec<u8>>> = BTreeMap::new();
    for slot in commits.iter_mut() {
        let commit = Arc::make_mut(slot);
        for change in &mut commit.changes {
            let key = (change.family, change.key.clone());
            change.prior = match seen.get(&key) {
                Some(value) => Prior::Value(value.clone()),
                None => Prior::Absent,
            };
            seen.insert(key, change.value.clone());
        }
    }
}

fn restore(
    families: &mut BTreeMap<FamilyId, Family>,
    commits: &[Arc<Commit>],
    report: &mut Report,
) {
    for commit in commits {
        let mut changes: BTreeMap<FamilyId, Rows> = BTreeMap::new();
        for change in &commit.changes {
            if commit.seq <= families[&change.family].frontier {
                report.covered += 1;
                continue;
            }
            report.replayed += 1;
            let cell = Cell { seq: commit.seq, value: change.value.clone() };
            changes.entry(change.family).or_default().insert(change.key.clone(), cell);
        }
        for (family, rows) in changes {
            families.get_mut(&family).expect("validated WAL family").apply(rows);
        }
    }
}

fn inspect_projection(
    families: &BTreeMap<FamilyId, Family>,
    commits: &[Arc<Commit>],
) -> Result<()> {
    let mut expected: BTreeMap<FamilyId, Rows> = BTreeMap::new();
    for commit in commits {
        for change in &commit.changes {
            if commit.seq <= families[&change.family].frontier {
                expected.entry(change.family).or_default().insert(change.key.clone(), Cell {
                    seq: commit.seq,
                    value: change.value.clone(),
                });
            }
        }
    }
    for (id, family) in families {
        let mut published = Rows::new();
        for run in &family.runs {
            published.extend(run.rows.iter().map(|(key, cell)| (key.clone(), cell.clone())));
        }
        if published != expected.remove(id).unwrap_or_default() {
            return Err(Error::Corrupt(format!("table projection differs from WAL for family {id}")));
        }
    }
    Ok(())
}

fn table_orphans(dir: &Path, manifest: &Manifest) -> Result<Vec<String>> {
    let files = manifest.files();
    let mut orphans = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let pending = name.strip_suffix(".pending").is_some_and(table_filename);
        if (pending || (table_filename(name) && !files.contains(name))) && entry.file_type()?.is_file() {
            orphans.push(name.to_owned());
        }
    }
    orphans.sort_unstable();
    Ok(orphans)
}

fn scan(root: &Path, manifest: Manifest) -> Result<Scanned> {
    let mut inventory = Inventory::scan(&root.join("wal"))?;
    let latest = inventory.commits.last().map_or(0, |commit| commit.seq);
    reconstruct_priors(&mut inventory.commits);
    let requests = validate_history(&manifest, &inventory.commits)?;
    let mut families = BTreeMap::new();
    let table_dir = root.join("tables");
    for version in manifest.families.values() {
        if version.frontier > latest {
            return Err(Error::Corrupt(format!(
                "family {} frontier {} is beyond WAL end {latest}", version.name, version.frontier
            )));
        }
        let runs = version.tables.iter()
            .map(|descriptor| Run::load(&table_dir, version.id, descriptor))
            .collect::<Result<_>>()?;
        families.insert(version.id, Family::new(version, runs));
    }
    let catalog = Catalog::load(root)?;
    let known: BTreeSet<_> = families.keys().copied().collect();
    feed::audit(&catalog, &inventory.commits, &known)?;
    let report = Report {
        latest,
        tail_bytes: inventory.segments.last().map_or(0, |s| s.bytes - s.safe_bytes),
        segments: inventory.segments.clone(),
        ..Report::default()
    };
    Ok(Scanned { manifest, families, catalog, inventory, requests, report })
}

fn reject_unowned_files(root: &Path) -> Result<()> {
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let file = entry.file_name();
        match file.to_str() {
            Some(OWNER | "MANIFEST.pending") if entry.file_type()?.is_file() => {}
            Some("wal" | "tables") if entry.file_type()?.is_dir() && fs::read_dir(entry.path())?.next().is_none() => {}
            _ => {
                return Err(Error::Corrupt(format!(
                    "manifest missing from directory containing {}", file.to_string_lossy()
                )));
            }
        }
    }
    Ok(())
}

pub struct Opened {
    pub owner: Owner,
    pub manifest: Manifest,
    pub families: BTreeMap<FamilyId, Family>,
    pub catalog: Catalog,
    pub wal: Wal,
    pub history: Vec<Arc<Commit>>,
    pub requests: BTreeMap<String, Arc<Commit>>,
    pub report: Report,
}

pub fn open(root: &Path, budget: u64) -> Result<Opened> {
    disk::ensure_dir(root)?;
    let owner = Owner::acquire(root, true)?;
    let manifest = match Manifest::load(root)? {
        Some(manifest) => {
            if !root.join("tables").is_dir() || !root.join("wal").is_dir() {
                return Err(Error::Corrupt("published storage directory is incomplete".into()));
            }
            manifest
        }
        None => {
            reject_unowned_files(root)?;
            disk::ensure_dir(&root.join("tables"))?;
            disk::ensure_dir(&root.join("wal"))?;
            let manifest = Manifest::default();
            manifest.publish(root)?;
            manifest
        }
    };
    let mut scanned = scan(root, manifest)?;
    let table_dir = root.join("tables");
    let orphans = table_orphans(&table_dir, &scanned.manifest)?;
    let (wal, trimmed) = scanned.inventory.open_writer(&root.join("wal"), budget)?;
    scanned.report.tail_bytes = trimmed;
    scanned.report.removed_files = disk::retire(&table_dir, orphans)?;
    restore(&mut scanned.families, &scanned.inventory.commits, &mut scanned.report);
    Ok(Opened {
        owner,
        manifest: scanned.manifest,
        families: scanned.families,
        catalog: scanned.catalog,
        wal,
        history: scanned.inventory.commits,
        requests: scanned.requests,
        report: scanned.report,
    })
}

pub fn inspect(root: &Path, deep: bool) -> Result<Inspection> {
    let _owner = Owner::acquire(root, false)?;
    let manifest = Manifest::load(root)?
        .ok_or_else(|| Error::Missing("storage manifest does not exist".into()))?;
    let scanned = scan(root, manifest)?;
    let replay = if deep {
        inspect_projection(&scanned.families, &scanned.inventory.commits)?;
        Some(audit::verify_replay(&scanned)?)
    } else {
        None
    };
    let unreferenced_tables = table_orphans(&root.join("tables"), &scanned.manifest)?;
    let families = scanned.manifest.families.values().map(|family| DiskFamily {
        id: family.id,
        name: family.name.clone(),
        frontier: family.frontier,
        tables: family.tables.len(),
        table_bytes: family.tables.iter().map(|table| table.bytes).sum(),
    }).collect();
    Ok(Inspection {
        report: scanned.report,
        generation: scanned.manifest.generation,
        families,
        subscriptions: scanned.catalog.subscriptions.len(),
        unreferenced_tables,
        replay,
    })
}

pub fn canonical_root(root: &Path) -> Result<PathBuf> {
    if root.as_os_str().is_empty() {
        return Err(Error::Invalid("empty storage path".into()));
    }
    disk::ensure_dir(root)?;
    Ok(fs::canonicalize(root)?)
}
