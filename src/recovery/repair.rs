//! Offline rebuild of one column family whose published table is missing.
//!
//! The engine cannot open a directory while a manifest-referenced table is
//! absent: [`crate::family::table::Run::load`] turns the missing file into a
//! corrupt-store error and [`super::scan`] loads every family before the
//! engine is constructed. This module is the deliberate operator remedy.
//!
//! # Recovery model
//!
//! The WAL retains the complete, checksummed commit history from sequence 1.
//! For the affected family `F` with persisted frontier `T`, the installed
//! projection at `T` is the last-writer-wins fold of every committed `F`
//! change with sequence `<= T` (values and tombstones alike). The repair
//! reconstructs that projection into one fresh sorted table, allocates a new
//! table number, and atomically repoints only `F`'s manifest entry at it.
//! `F`'s frontier is deliberately left at `T`; commits above `T` stay in the
//! WAL and are replayed into the active generation by the next
//! [`crate::batch::Engine::open`], recovering the family's unflushed writes.
//!
//! Every safety gate (WAL continuity/checksums, frontier bounds, subscription
//! consistency, non-empty reconstruction) runs before any mutation. The write
//! protocol is atomic at each boundary and deterministic on retry: an
//! interrupted attempt leaves only the old manifest plus unreferenced scratch
//! or table files, which the next attempt overwrites or the next open reaps.

use super::Owner;
use super::validate_history;
use crate::batch::model::Commit;
use crate::family::Cell;
use crate::family::table::{MAX_ROWS, Run};
use crate::feed;
use crate::feed::catalog::Catalog;
use crate::recovery::control::{Control, Stage};
use crate::version::{Manifest, TableRef, disk};
use crate::wal::Inventory;
use crate::{Error, FamilyId, Result, Seq};
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;

/// Scratch directory (inside the store root, same filesystem) used while
/// staging the rebuilt table. It is private to repair and removed on
/// completion; a crashed attempt leaves it behind and the next run wipes it.
pub const REPAIR_DIR: &str = ".cedar-repair";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MissingTable {
    pub number: u64,
    pub min_seq: Seq,
    pub max_seq: Seq,
    pub rows: u64,
    pub bytes: u64,
    pub filename: String,
}

impl MissingTable {
    fn from_ref(id: FamilyId, descriptor: &TableRef) -> Self {
        Self {
            number: descriptor.number,
            min_seq: descriptor.min_seq,
            max_seq: descriptor.max_seq,
            rows: descriptor.rows,
            bytes: descriptor.bytes,
            filename: descriptor.filename(id),
        }
    }
}

#[derive(Clone, Debug)]
pub struct FamilyDiagnosis {
    pub id: FamilyId,
    pub name: String,
    pub frontier: Seq,
    pub tables: usize,
    pub missing: Vec<MissingTable>,
}

impl FamilyDiagnosis {
    pub fn is_broken(&self) -> bool {
        !self.missing.is_empty()
    }
}

#[derive(Clone, Debug)]
pub struct Diagnosis {
    pub generation: u64,
    pub latest: Seq,
    pub commits: usize,
    pub subscriptions: usize,
    pub families: Vec<FamilyDiagnosis>,
}

#[derive(Clone, Debug)]
pub struct Preview {
    pub name: String,
    pub id: FamilyId,
    pub frontier: Seq,
    pub latest: Seq,
    pub missing: Vec<MissingTable>,
    pub rows: usize,
    pub live: usize,
    pub tombstones: usize,
    pub wal_changes: usize,
    pub landed_changes: usize,
    pub tail_changes: usize,
}

#[derive(Clone, Debug)]
pub struct RepairOutcome {
    pub name: String,
    pub id: FamilyId,
    pub frontier: Seq,
    pub latest: Seq,
    pub missing_numbers: Vec<u64>,
    /// Table numbers that were in the family's manifest entry and are replaced
    /// by the single rebuilt run (the missing one plus any surviving runs).
    pub replaced_numbers: Vec<u64>,
    pub new_number: u64,
    pub table: TableRef,
    pub rows: usize,
    pub live: usize,
    pub tombstones: usize,
    pub wal_changes: usize,
    pub landed_changes: usize,
    pub tail_changes: usize,
    /// True when the family already referenced only present tables; the run
    /// was a no-op (used to make repeated invocation safe).
    pub already_healthy: bool,
}

struct Context {
    manifest: Manifest,
    inventory: Inventory,
    catalog: Catalog,
}

/// Convert any WAL scan failure into an explicit history-completeness refusal.
fn history_gate(error: Error) -> Error {
    Error::Corrupt(format!("repair refuses: complete WAL history cannot be proved ({error})"))
}

fn load_context(root: &Path) -> Result<Context> {
    let manifest = Manifest::load(root)?
        .ok_or_else(|| Error::Missing("storage manifest does not exist".into()))?;
    // Inventory::scan enforces segment naming/sequence continuity, frame
    // magic, CRC32 checksums and prepare/commit pairing for the whole log.
    let inventory = Inventory::scan(&root.join("wal")).map_err(history_gate)?;
    // Token uniqueness and family identity/name agreement across every commit.
    validate_history(&manifest, &inventory.commits)?;
    let latest = inventory.commits.last().map_or(0, |commit| commit.seq);
    for version in manifest.families.values() {
        if version.frontier > latest {
            return Err(Error::Corrupt(format!(
                "repair refuses: family {} frontier {} is beyond WAL end {latest}",
                version.name, version.frontier
            )));
        }
    }
    let catalog = Catalog::load(root)?;
    let known: BTreeSet<FamilyId> = manifest.families.keys().copied().collect();
    // Subscription cursors and persisted pending deliveries must match the
    // retained history; repair never rewrites SUBSCRIPTIONS.
    feed::audit(&catalog, &inventory.commits, &known)?;
    Ok(Context { manifest, inventory, catalog })
}

fn resolve_family<'a>(manifest: &'a Manifest, selector: &str) -> Result<&'a crate::version::FamilyVersion> {
    // Protocol-level identity is the stable name; accept a numeric id too.
    if let Some(version) = manifest.families.values().find(|family| family.name == selector) {
        return Ok(version);
    }
    if let Ok(id) = selector.parse::<FamilyId>() {
        if let Some(version) = manifest.families.get(&id) {
            return Ok(version);
        }
    }
    Err(Error::Missing(format!("no column family {selector}")))
}

fn missing_descriptors(root: &Path, version: &crate::version::FamilyVersion) -> Result<Vec<MissingTable>> {
    let table_dir = root.join("tables");
    let mut missing = Vec::new();
    for descriptor in &version.tables {
        let path = table_dir.join(descriptor.filename(version.id));
        match fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => {
                return Err(Error::Corrupt(format!(
                    "repair refuses: published table is not a regular file: {}",
                    path.display()
                )));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                missing.push(MissingTable::from_ref(version.id, descriptor));
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(missing)
}

/// Fold all of one family's committed changes, splitting at the persisted
/// frontier. Returns the projected rows through `frontier` plus counters.
fn rebuild_projection(
    history: &[Arc<Commit>],
    family: FamilyId,
    frontier: Seq,
) -> (crate::family::Rows, usize, usize, usize) {
    let mut rows = crate::family::Rows::new();
    let mut wal_changes = 0usize;
    let mut landed_changes = 0usize;
    let mut tail_changes = 0usize;
    for commit in history {
        for change in &commit.changes {
            if change.family != family {
                continue;
            }
            wal_changes += 1;
            let cell = Cell { seq: commit.seq, value: change.value.clone() };
            if commit.seq <= frontier {
                // Commits are ordered by sequence; inserting in order gives
                // last-writer-wins exactly like the open-time replay.
                rows.insert(change.key.clone(), cell);
                landed_changes += 1;
            } else {
                tail_changes += 1;
            }
        }
    }
    (rows, wal_changes, landed_changes, tail_changes)
}

fn diagnosis_of(context: &Context, root: &Path) -> Result<Diagnosis> {
    let latest = context.inventory.commits.last().map_or(0, |commit| commit.seq);
    let mut families = Vec::new();
    for version in context.manifest.families.values() {
        let missing = missing_descriptors(root, version)?;
        families.push(FamilyDiagnosis {
            id: version.id,
            name: version.name.clone(),
            frontier: version.frontier,
            tables: version.tables.len(),
            missing,
        });
    }
    Ok(Diagnosis {
        generation: context.manifest.generation,
        latest,
        commits: context.inventory.commits.len(),
        subscriptions: context.catalog.subscriptions.len(),
        families,
    })
}

/// Read-only diagnosis: lists every family and its missing published tables.
/// Acquires the store's exclusive advisory lock, so a running service or
/// another repair is reported as `Busy`.
pub fn diagnose(root: &Path) -> Result<Diagnosis> {
    let _owner = Owner::acquire(root, false)?;
    let context = load_context(root)?;
    diagnosis_of(&context, root)
}

/// Compute exactly what [`repair_family`] would rebuild without touching the
/// directory. Fails with the same refusal errors the real repair would.
pub fn preview_family(root: &Path, selector: &str) -> Result<Preview> {
    let _owner = Owner::acquire(root, false)?;
    let context = load_context(root)?;
    let version = resolve_family(&context.manifest, selector)?.clone();
    let missing = missing_descriptors(root, &version)?;
    let latest = context.inventory.commits.last().map_or(0, |commit| commit.seq);
    let (rows, wal_changes, landed_changes, tail_changes) =
        rebuild_projection(&context.inventory.commits, version.id, version.frontier);
    let live = rows.values().filter(|cell| cell.value.is_some()).count();
    Ok(Preview {
        name: version.name,
        id: version.id,
        frontier: version.frontier,
        latest,
        missing,
        rows: rows.len(),
        live,
        tombstones: rows.len() - live,
        wal_changes,
        landed_changes,
        tail_changes,
    })
}

fn clean_scratch(root: &Path) {
    // Our own disposable staging tree. Ignore absence; the ownership lock
    // guarantees no other repair is concurrently using it.
    let _ = fs::remove_dir_all(root.join(REPAIR_DIR));
}

/// Rebuild one family selected by name (or numeric id). This is the supported
/// repair entry point and is safe to invoke again after an interruption or
/// after a successful repair.
pub fn repair_family(root: &Path, selector: &str, control: &Control) -> Result<RepairOutcome> {
    let root = fs::canonicalize(root)?;
    let _owner = Owner::acquire(&root, false)?;
    let context = load_context(&root)?;
    let version = resolve_family(&context.manifest, selector)?.clone();
    let missing = missing_descriptors(&root, &version)?;
    let latest = context.inventory.commits.last().map_or(0, |commit| commit.seq);
    let missing_numbers = missing.iter().map(|table| table.number).collect::<Vec<_>>();
    let replaced_numbers = version.tables.iter().map(|table| table.number).collect::<Vec<_>>();

    if missing.is_empty() {
        // Nothing is missing: either the store is healthy or a previous
        // attempt already published the rebuild. Remove leftover scratch and
        // report success without rewriting the manifest.
        clean_scratch(&root);
        let (rows, wal_changes, landed_changes, tail_changes) =
            rebuild_projection(&context.inventory.commits, version.id, version.frontier);
        let live = rows.values().filter(|cell| cell.value.is_some()).count();
        let table = version
            .tables
            .last()
            .cloned()
            .unwrap_or_else(|| TableRef { number: 0, min_seq: 0, max_seq: 0, rows: 0, bytes: 0 });
        return Ok(RepairOutcome {
            name: version.name,
            id: version.id,
            frontier: version.frontier,
            latest,
            missing_numbers,
            replaced_numbers: Vec::new(),
            new_number: table.number,
            table,
            rows: rows.len(),
            live,
            tombstones: rows.len() - live,
            wal_changes,
            landed_changes,
            tail_changes,
            already_healthy: true,
        });
    }

    // ---- Completeness proof before the first mutation ---------------------
    let (rows, wal_changes, landed_changes, tail_changes) =
        rebuild_projection(&context.inventory.commits, version.id, version.frontier);
    if rows.is_empty() {
        return Err(Error::Corrupt(format!(
            "repair refuses: WAL history proves no committed state for family {} through frontier {}",
            version.name, version.frontier
        )));
    }
    if rows.len() > MAX_ROWS {
        return Err(Error::Limit(format!("rebuilt family {} exceeds table row limit", version.name)));
    }

    // ---- Build the replacement table under a fresh allocation -------------
    // The number comes from the on-disk manifest allocator. An interrupted
    // earlier attempt may already have installed an unreferenced file with
    // this same number; the deterministic encoding is identical and the
    // atomic rename below replaces it.
    let mut next_manifest = context.manifest.clone();
    let new_number = next_manifest.allocate_table()?;
    next_manifest.bump()?;

    clean_scratch(&root);
    let stage_dir = root.join(REPAIR_DIR).join("staging");
    disk::ensure_dir(&stage_dir)?;
    let run = Run::save(&stage_dir, version.id, new_number, Arc::new(rows.clone()))?;

    // Install the table into tables/ atomically, then make its directory
    // durable. It is not referenced by any manifest until the next step, so a
    // crash here leaves exactly the engine's familiar unpublished-table state.
    let table_dir = root.join("tables");
    let filename = run.descriptor.filename(version.id);
    fs::rename(stage_dir.join(&filename), table_dir.join(&filename))?;
    disk::sync_dir(&table_dir)?;
    control.at(Stage::TableReady);

    // Re-read the installed file through the strict decoder (magic, identity,
    // count, ordering, CRC envelope and descriptor bounds) before publishing.
    let verified = Run::load(&table_dir, version.id, &run.descriptor)?;
    debug_assert_eq!(verified.rows.len(), run.rows.len());

    // ---- Commit point: repoint only this family's manifest entry ----------
    // Frontier T is preserved: the rebuilt table is the projection through T,
    // and open-time replay recovers seq > T into the active generation.
    let family_version = next_manifest
        .families
        .get_mut(&version.id)
        .expect("resolved family id exists in cloned manifest");
    family_version.tables = vec![run.descriptor.clone()];
    next_manifest.publish(&root)?;
    control.at(Stage::ManifestSync);

    clean_scratch(&root);
    let _ = disk::sync_dir(&root);

    let live = rows.values().filter(|cell| cell.value.is_some()).count();
    Ok(RepairOutcome {
        name: version.name,
        id: version.id,
        frontier: version.frontier,
        latest,
        missing_numbers,
        replaced_numbers,
        new_number,
        table: run.descriptor.clone(),
        rows: rows.len(),
        live,
        tombstones: rows.len() - live,
        wal_changes,
        landed_changes,
        tail_changes,
        already_healthy: false,
    })
}

/// Repair every family that currently has at least one missing published
/// table, one independent manifest transition per family.
pub fn repair_all(root: &Path, control: &Control) -> Result<Vec<RepairOutcome>> {
    let diagnosis = diagnose(root)?;
    let broken = diagnosis
        .families
        .into_iter()
        .filter(FamilyDiagnosis::is_broken)
        .map(|family| family.name)
        .collect::<Vec<_>>();
    let mut outcomes = Vec::with_capacity(broken.len());
    for name in &broken {
        outcomes.push(repair_family(root, name, control)?);
    }
    Ok(outcomes)
}

/// Convenience for callers that only need the report printed by the CLI.
pub fn repair_path(root: impl AsRef<Path>, selector: &str) -> Result<RepairOutcome> {
    repair_family(root.as_ref(), selector, &Control::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::model::{Mutation, Request};
    use crate::batch::{Engine, Options};
    use std::path::PathBuf;

    fn mutation(family: &str, key: &[u8], value: Option<&[u8]>) -> Mutation {
        Mutation { family: family.into(), key: key.to_vec(), value: value.map(<[u8]>::to_vec) }
    }

    struct Temp(PathBuf);

    impl Temp {
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "cedarspan-repair-{}-{label}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos(),
                std::process::id()
            ));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn rebuilds_missing_only_table_and_keeps_tail() {
        let root = Temp::new("only");
        let pending_id;
        {
            let engine = Engine::open(&root.0, Options::default()).unwrap();
            engine.create_family("orders").unwrap();
            engine.create_family("catalog").unwrap();
            engine.subscribe("ops", &["orders".to_owned()], crate::feed::Start::After(0)).unwrap();
            engine.commit(Request {
                token: Some("t1".into()),
                checks: vec![],
                writes: vec![
                    mutation("orders", b"o1", Some(b"order-1")),
                    mutation("catalog", b"c1", Some(b"cat-1")),
                ],
            }).unwrap();
            engine.flush("orders").unwrap();
            engine.commit(Request {
                token: Some("t2".into()),
                checks: vec![],
                writes: vec![
                    mutation("orders", b"o1", None),
                    mutation("orders", b"o2", Some(b"order-2")),
                ],
            }).unwrap();
            engine.flush("orders").unwrap();
            engine.commit(Request {
                token: Some("t3".into()),
                checks: vec![],
                writes: vec![
                    mutation("orders", b"o3", Some(b"order-3")),
                    mutation("orders", b"o2", None),
                ],
            }).unwrap();
            pending_id = engine.poll("ops", 8).unwrap().id.unwrap();
        }
        // The only orders table after two flushes is the second run (number 3);
        // delete BOTH orders tables to simulate loss of every published run.
        for entry in fs::read_dir(root.0.join("tables")).unwrap() {
            let entry = entry.unwrap();
            if entry.file_name().to_string_lossy().starts_with("f00000001-") {
                fs::remove_file(entry.path()).unwrap();
            }
        }
        assert!(diagnose(&root.0).unwrap().families.iter()
            .find(|f| f.name == "orders").unwrap().missing.len() == 2);

        let outcome = repair_family(&root.0, "orders", &Control::default()).unwrap();
        assert!(!outcome.already_healthy);
        assert_eq!(outcome.frontier, 2);
        assert_eq!(outcome.tail_changes, 2);
        assert_eq!(outcome.rows, 2); // o1 tombstone seq2, o2 value seq2
        assert_eq!(outcome.tombstones, 1);

        // Deep inspection of the repaired directory must pass its projection
        // proof for every family.
        let inspection = crate::recovery::inspect(&root.0, true).unwrap();
        assert_eq!(inspection.report.latest, 3);

        let engine = Engine::open(&root.0, Options::default()).unwrap();
        assert_eq!(engine.view().get("orders", b"o1").unwrap().unwrap().value, None);
        assert_eq!(engine.view().get("orders", b"o2").unwrap().unwrap().value, None);
        assert_eq!(
            engine.view().get("orders", b"o3").unwrap().unwrap().value.as_deref(),
            Some(b"order-3".as_slice()),
        );
        assert_eq!(
            engine.view().get("catalog", b"c1").unwrap().unwrap().value.as_deref(),
            Some(b"cat-1".as_slice()),
        );
        // The persisted pending delivery survives with its original identity.
        let redelivery = engine.poll("ops", 8).unwrap();
        assert_eq!(redelivery.id, Some(pending_id));
        assert_eq!(redelivery.commits.len(), 3);
        engine.confirm("ops", pending_id).unwrap();
        drop(engine);

        // Retrying the repair on the repaired directory is a no-op success.
        let again = repair_family(&root.0, "orders", &Control::default()).unwrap();
        assert!(again.already_healthy);
        assert!(diagnose(&root.0).unwrap().families.iter().all(|f| f.missing.is_empty()));
    }

    #[test]
    fn refuses_when_wal_history_is_gone_and_keeps_directory() {
        let root = Temp::new("history");
        {
            let engine = Engine::open(&root.0, Options::default()).unwrap();
            engine.create_family("orders").unwrap();
            engine.commit(Request {
                token: Some("t1".into()),
                checks: vec![],
                writes: vec![mutation("orders", b"o1", Some(b"order-1"))],
            }).unwrap();
            engine.flush("orders").unwrap();
        }
        let manifest_before = fs::read(root.0.join("MANIFEST")).unwrap();
        let table_before = fs::read(root.0.join("tables/f00000001-0000000000000001.sst")).unwrap();
        // Remove the sole WAL segment: history cannot prove the frontier.
        for entry in fs::read_dir(root.0.join("wal")).unwrap() {
            fs::remove_file(entry.unwrap().path()).unwrap();
        }
        let error = repair_family(&root.0, "orders", &Control::default()).unwrap_err();
        assert!(matches!(error, Error::Corrupt(_)), "got {error:?}");
        // Original manifest and published table are untouched; no scratch was made.
        assert_eq!(fs::read(root.0.join("MANIFEST")).unwrap(), manifest_before);
        assert_eq!(
            fs::read(root.0.join("tables/f00000001-0000000000000001.sst")).unwrap(),
            table_before,
        );
        assert!(!root.0.join(REPAIR_DIR).exists());
    }
}
