use cedarspan::batch::model::{Condition, Mutation, Request, Test};
use cedarspan::batch::{Engine, Options};
use cedarspan::family::range::{Direction, Range};
use cedarspan::family::table::MAX_BYTES;
use cedarspan::feed::Start;
use cedarspan::{Error, recovery};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "cedarspan-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn store(&self) -> &Path {
        &self.0
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

fn mutation(family: &str, key: &[u8], value: Option<&[u8]>) -> Mutation {
    Mutation { family: family.into(), key: key.to_vec(), value: value.map(<[u8]>::to_vec) }
}

fn request(token: &str, writes: Vec<Mutation>) -> Request {
    Request { token: Some(token.into()), checks: Vec::new(), writes }
}

#[test]
fn mixed_frontiers_and_duplicate_recovery() {
    let root = Temp::new();
    let pending_id;
    let batch = request("pair", vec![mutation("red", b"k", Some(b"r")), mutation("blue", b"k", Some(b"b"))]);
    {
        let engine = Engine::open(root.store(), Options::default()).unwrap();
        engine.create_family("red").unwrap();
        engine.create_family("blue").unwrap();
        engine.subscribe("reader", &["red".into()], Start::After(0)).unwrap();
        assert_eq!(engine.commit(batch.clone()).unwrap().seq, 1);
        let snapshot = engine.view();
        assert_eq!(engine.flush("red").unwrap().through, 1);
        pending_id = engine.poll("reader", 1).unwrap().id.unwrap();
        assert_eq!(snapshot.get("blue", b"k").unwrap().unwrap().value.as_deref(), Some(&b"b"[..]));
        assert!(matches!(Engine::open(root.store(), Options::default()), Err(Error::Busy(_))));
    }
    let engine = Engine::open(root.store(), Options::default()).unwrap();
    let status = engine.status();
    assert_eq!((status.recovery.covered, status.recovery.replayed), (1, 1));
    let replayed = engine.poll("reader", 3).unwrap();
    assert_eq!(replayed.id, Some(pending_id));
    assert_eq!(replayed.commits[0].changes.len(), 2);
    let receipt = engine.commit(batch).unwrap();
    assert!(receipt.duplicate);
    assert_eq!(receipt.seq, 1);
    assert_eq!(engine.confirm("reader", pending_id).unwrap().cursor, 1);
    drop(engine);
    let inspection = recovery::inspect(root.store(), true).unwrap();
    assert_eq!(inspection.report.latest, 1);
    let engine = Engine::open(root.store(), Options::default()).unwrap();
    assert_eq!(engine.poll("reader", 1).unwrap().id, None);
    assert!(engine.confirm("reader", pending_id).unwrap().duplicate);
}

#[test]
fn tombstones_ranges_pinned_views_and_condition_order() {
    let root = Temp::new();
    let engine = Engine::open(root.store(), Options::default()).unwrap();
    engine.create_family("a").unwrap();
    engine.create_family("b").unwrap();
    engine.commit(request("base", vec![
        mutation("a", b"", Some(b"")),
        mutation("a", &[0], Some(b"low")),
        mutation("a", &[255], Some(b"high")),
    ])).unwrap();
    engine.flush("a").unwrap();
    let old = engine.view();
    let failed = Request {
        token: Some("next".into()),
        checks: vec![Condition { family: "a".into(), key: vec![], test: Test::Missing }],
        writes: vec![mutation("a", &[0], None), mutation("b", b"z", Some(b"z"))],
    };
    assert!(matches!(engine.commit(failed.clone()), Err(Error::Conflict(_))));
    assert!(engine.view().get("b", b"z").unwrap().is_none());
    let mut accepted = failed;
    accepted.checks[0].test = Test::Revision(1);
    engine.commit(accepted).unwrap();
    engine.flush("a").unwrap();
    let merged = engine.compact("a").unwrap();
    assert_eq!(merged.retired, 2);
    let range = Range { direction: Direction::Reverse, ..Range::default() };
    let page = engine.view().scan("a", &range, 1).unwrap();
    assert_eq!(page.rows[0].key, [255]);
    assert!(page.more);
    let after = Range { after: Some(vec![255]), ..range };
    let page = engine.view().scan("a", &after, 1).unwrap();
    assert!(page.rows[0].key.is_empty());
    assert!(!page.more);
    assert_eq!(old.scan("a", &Range::default(), 8).unwrap().rows.len(), 3);
    assert_eq!(engine.view().get("a", &[0]).unwrap().unwrap().value, None);
    assert_eq!(engine.runs("a", 0, 4, true).unwrap().runs.len(), 1);
}

#[test]
fn compaction_splits_into_multiple_tables_within_the_file_limit() {
    // Several flushed runs whose merged projection exceeds one sorted table
    // must still compact: every produced file stays within MAX_BYTES, hot keys
    // and deletions resolve correctly across split boundaries, and a view
    // pinned before compaction remains fully pageable.
    let root = Temp::new();
    let engine = Engine::open(root.store(), Options::default()).unwrap();
    engine.create_family("big").unwrap();

    // Values cap at 16 KiB, batches at 256 mutations / 512 KiB payload and
    // active memory at 64 MiB. Build the family through 275 small flushes of
    // 40 rows at ~12 KiB each; the merged projection is ~135 MiB, beyond the
    // 128 MiB per-table limit but legal once split across files.
    const ROWS: u32 = 11_000;
    const VALUE_LEN: usize = 12 * 1024;
    const BATCH: u32 = 40;
    let mut flushed = 0;
    for base in (0..ROWS).step_by(BATCH as usize) {
        let end = (base + BATCH).min(ROWS);
        let writes = (base..end)
            .map(|index| mutation("big", &index.to_be_bytes(), Some(&vec![0xa5; VALUE_LEN])))
            .collect();
        engine.commit(request(&format!("put-{base}"), writes)).unwrap();
        engine.flush("big").unwrap();
        flushed += 1;
    }

    // Overwrite a hot key near each end of the order and delete another so the
    // revisions and tombstones must survive the split boundaries.
    engine.commit(request("rewrite", vec![
        mutation("big", &0u32.to_be_bytes(), Some(b"first")),
        mutation("big", &(ROWS - 1).to_be_bytes(), Some(b"last")),
        mutation("big", &(ROWS / 2).to_be_bytes(), None),
    ])).unwrap();
    engine.flush("big").unwrap();
    let old = engine.view();

    let report = engine.compact("big").unwrap();
    assert!(report.table.is_some());
    assert_eq!(report.retired, flushed + 1);
    // The merged projection is larger than one file, so at least two tables
    // were produced and every physical file is within the per-file limit.
    let runs = engine.runs("big", 0, 32, true).unwrap();
    assert!(runs.runs.len() >= 2, "expected split output, got {}", runs.runs.len());
    for run in &runs.runs {
        assert!(run.descriptor.bytes <= MAX_BYTES as u64);
        assert!(run.descriptor.rows > 0);
    }
    // Adjacent tables cover disjoint, ordered key spaces.
    for pair in runs.runs.windows(2) {
        assert!(pair[0].last_key < pair[1].first_key);
        assert!(pair[0].descriptor.number < pair[1].descriptor.number);
    }

    // Hot-key overwrite and the tombstone read correctly regardless of where
    // the split landed.
    assert_eq!(engine.view().get("big", &0u32.to_be_bytes()).unwrap().unwrap().value, Some(b"first".to_vec()));
    assert_eq!(engine.view().get("big", &(ROWS - 1).to_be_bytes()).unwrap().unwrap().value, Some(b"last".to_vec()));
    assert_eq!(engine.view().get("big", &(ROWS / 2).to_be_bytes()).unwrap().unwrap().value, None);
    let untouched = engine.view().get("big", &1u32.to_be_bytes()).unwrap().unwrap();
    assert_eq!(untouched.value.unwrap().len(), VALUE_LEN);

    // The pre-compaction view is still fully pageable across the retired runs.
    let mut seen = 0usize;
    let mut after = None;
    loop {
        let range = Range { after: after.clone(), ..Range::default() };
        let page = old.scan("big", &range, 128).unwrap();
        seen += page.rows.len();
        match page.more {
            true => after = Some(page.rows.last().unwrap().key.clone()),
            false => break,
        }
    }
    assert_eq!(seen, (ROWS - 1) as usize); // one live row is the tombstone
    // The same paging on the current split view yields the same live row count.
    let mut seen_now = 0usize;
    let mut after = None;
    loop {
        let range = Range { after: after.clone(), ..Range::default() };
        let page = engine.view().scan("big", &range, 128).unwrap();
        seen_now += page.rows.len();
        match page.more {
            true => after = Some(page.rows.last().unwrap().key.clone()),
            false => break,
        }
    }
    assert_eq!(seen_now, (ROWS - 1) as usize);

    // Reopening the directory reconstructs every split table and the WAL audit
    // projection agrees with the on-disk merge.
    let split_count = runs.runs.len();
    drop(old);
    drop(runs);
    drop(engine);
    let reopened = Engine::open(root.store(), Options::default()).unwrap();
    assert_eq!(reopened.view().get("big", &0u32.to_be_bytes()).unwrap().unwrap().value, Some(b"first".to_vec()));
    assert_eq!(reopened.view().get("big", &(ROWS / 2).to_be_bytes()).unwrap().unwrap().value, None);
    drop(reopened);
    let inspection = recovery::inspect(root.store(), true).unwrap();
    let family = inspection.families.iter().find(|family| family.name == "big").unwrap();
    assert_eq!(family.tables, split_count);
    assert!(inspection.unreferenced_tables.is_empty());
}
