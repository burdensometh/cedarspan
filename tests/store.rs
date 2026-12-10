use cedarspan::batch::model::{Condition, Mutation, Request, Test};
use cedarspan::batch::{Engine, Options};
use cedarspan::family::range::{Direction, Range};
use cedarspan::feed::Start;
use cedarspan::version::table_name;
use cedarspan::{Error, FamilyId, recovery};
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

fn open_engine(root: &Path) -> Engine {
    Engine::open(root, Options::default()).unwrap()
}

fn family_id(engine: &Engine, name: &str) -> FamilyId {
    engine.status().families.into_iter().find(|family| family.name == name).unwrap().id
}

fn table_paths(root: &Path, family: FamilyId) -> Vec<PathBuf> {
    let mut paths: Vec<_> = std::fs::read_dir(root.join("tables"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name().and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(&format!("f{family:08x}-")))
        })
        .collect();
    paths.sort();
    paths
}

fn write_batch(engine: &Engine, token: &str, pairs: Vec<(&str, &[u8])>) {
    let writes = pairs.into_iter()
        .map(|(family, key)| mutation(family, key, Some(b"v")))
        .collect();
    engine.commit(request(token, writes)).unwrap();
}

#[test]
fn online_verification_failure_quarantines_the_family_immediately() {
    let root = Temp::new();
    let engine = open_engine(root.store());
    engine.create_family("bad").unwrap();
    engine.create_family("good").unwrap();
    write_batch(&engine, "t1", vec![("bad", b"k1"), ("good", b"k1")]);
    engine.flush("bad").unwrap();
    engine.flush("good").unwrap();
    let bad_id = family_id(&engine, "bad");

    // Tamper with the published table on disk while the process keeps running.
    let table = table_paths(root.store(), bad_id).pop().unwrap();
    let mut bytes = std::fs::read(&table).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(&table, bytes).unwrap();

    // The online check detects the checksum failure and reports corruption...
    let error = engine.runs("bad", 0, 4, true).unwrap_err();
    assert!(matches!(error, Error::Corrupt(_)), "got {error:?}");

    // ...and the family is immediately quarantined inside the same process.
    assert_eq!(engine.quarantined(), vec![(bad_id, error.to_string())]);

    // Reads of the failed family are explicitly refused.
    assert!(matches!(engine.view().get("bad", b"k1"), Err(Error::Quarantined(_))));
    assert!(matches!(engine.view().scan("bad", &Range::default(), 4), Err(Error::Quarantined(_))));

    // A view captured before the failure also fails closed, because views
    // share the engine's live quarantine state rather than copying it.
    let earlier = engine.view();
    assert!(matches!(earlier.get("bad", b"k1"), Err(Error::Quarantined(_))));
    assert!(earlier.get("good", b"k1").unwrap().is_some());

    // Writes limited to the failed family are refused.
    let denied = request("only-bad", vec![mutation("bad", b"k2", Some(b"x"))]);
    assert!(matches!(engine.commit(denied), Err(Error::Quarantined(_))));

    // A mixed-family batch cannot modify the healthy family either.
    let mixed = request("mixed", vec![
        mutation("bad", b"k2", Some(b"x")),
        mutation("good", b"k2", Some(b"x")),
    ]);
    assert!(matches!(engine.commit(mixed), Err(Error::Quarantined(_))));
    assert!(engine.view().get("good", b"k2").unwrap().is_none());

    // The healthy family keeps serving reads and writes in the same process.
    write_batch(&engine, "t2", vec![("good", b"k3")]);
    assert_eq!(engine.view().get("good", b"k3").unwrap().unwrap().value.as_deref(), Some(&b"v"[..]));
    assert_eq!(engine.view().get("good", b"k1").unwrap().unwrap().value.as_deref(), Some(&b"v"[..]));
    engine.flush("good").unwrap();
    assert_eq!(engine.runs("good", 0, 4, true).unwrap().runs.len(), 2);

    // Maintenance on the failed family is refused as well.
    assert!(matches!(engine.flush("bad"), Err(Error::Quarantined(_))));
    assert!(matches!(engine.compact("bad"), Err(Error::Quarantined(_))));
}

#[test]
fn quarantine_survives_reopen_and_isolates_missing_files() {
    let root = Temp::new();
    let bad_id;
    {
        let engine = open_engine(root.store());
        engine.create_family("bad").unwrap();
        engine.create_family("good").unwrap();
        write_batch(&engine, "t1", vec![("bad", b"k1"), ("good", b"k1")]);
        engine.flush("bad").unwrap();
        engine.flush("good").unwrap();
        bad_id = family_id(&engine, "bad");
        let table = table_paths(root.store(), bad_id).pop().unwrap();
        std::fs::remove_file(table).unwrap();
        let error = engine.runs("bad", 0, 4, true).unwrap_err();
        assert!(matches!(error, Error::Corrupt(_)));
    }

    // Reopening must not fail wholesale: the damaged family comes up
    // quarantined while the healthy family is fully available.
    let engine = open_engine(root.store());
    assert_eq!(engine.quarantined().into_iter().map(|(id, _)| id).collect::<Vec<_>>(), vec![bad_id]);
    assert!(matches!(engine.view().get("bad", b"k1"), Err(Error::Quarantined(_))));
    assert!(matches!(
        engine.commit(request("again", vec![mutation("bad", b"k", Some(b"z"))])),
        Err(Error::Quarantined(_))
    ));
    write_batch(&engine, "t2", vec![("good", b"k2")]);
    assert_eq!(engine.view().get("good", b"k2").unwrap().unwrap().value.as_deref(), Some(&b"v"[..]));
    engine.flush("good").unwrap();

    // The durable marker is visible to offline inspection (the owner lock is
    // released when the engine drops at the end of this scope).
    drop(engine);
    let inspection = recovery::inspect(root.store(), true).unwrap();
    let damaged = inspection.families.iter().find(|family| family.name == "bad").unwrap();
    assert!(damaged.quarantined.is_some());
    let healthy = inspection.families.iter().find(|family| family.name == "good").unwrap();
    assert!(healthy.quarantined.is_none());

    // A second reopen still enforces the isolation.
    let again = open_engine(root.store());
    assert!(matches!(again.view().scan("bad", &Range::default(), 2), Err(Error::Quarantined(_))));
    write_batch(&again, "t3", vec![("good", b"k4")]);
}

#[test]
fn open_tolerates_an_unmarked_corrupt_family_and_marks_it() {
    let root = Temp::new();
    let bad_id;
    {
        let engine = open_engine(root.store());
        engine.create_family("bad").unwrap();
        engine.create_family("good").unwrap();
        write_batch(&engine, "t1", vec![("bad", b"k1"), ("good", b"k1")]);
        engine.flush("bad").unwrap();
        engine.flush("good").unwrap();
        bad_id = family_id(&engine, "bad");
    }

    // Corrupt the table without going through an online check first, so no
    // QUARANTINE marker exists yet when the store is reopened.
    let table = root.store().join("tables").join(table_name(bad_id, 1));
    let mut bytes = std::fs::read(&table).unwrap();
    bytes[12] ^= 0xff;
    std::fs::write(&table, bytes).unwrap();

    let engine = open_engine(root.store());
    assert_eq!(engine.quarantined().into_iter().map(|(id, _)| id).collect::<Vec<_>>(), vec![bad_id]);
    assert!(matches!(engine.view().get("bad", b"k1"), Err(Error::Quarantined(_))));
    // The marker was persisted during open, so another reopen stays isolated.
    drop(engine);
    let again = open_engine(root.store());
    assert!(matches!(again.view().get("bad", b"k1"), Err(Error::Quarantined(_))));
    assert_eq!(again.view().get("good", b"k1").unwrap().unwrap().value.as_deref(), Some(&b"v"[..]));
}

#[test]
fn mixed_batch_is_atomic_with_respect_to_quarantine() {
    let root = Temp::new();
    let engine = open_engine(root.store());
    engine.create_family("bad").unwrap();
    engine.create_family("good").unwrap();
    write_batch(&engine, "seed", vec![("bad", b"k"), ("good", b"k")]);
    engine.flush("bad").unwrap();
    engine.flush("good").unwrap();
    let bad_id = family_id(&engine, "bad");
    let table = table_paths(root.store(), bad_id).pop().unwrap();
    std::fs::remove_file(table).unwrap();
    engine.runs("bad", 0, 4, true).unwrap_err();

    let before = engine.status().latest;
    for token in ["m1", "m2", "m3"] {
        let mixed = request(token, vec![
            mutation("bad", b"a", Some(b"1")),
            mutation("good", b"a", Some(b"1")),
        ]);
        assert!(matches!(engine.commit(mixed), Err(Error::Quarantined(_))));
    }
    // No sequence was consumed and the healthy family saw no modifications.
    assert_eq!(engine.status().latest, before);
    assert!(engine.view().get("good", b"a").unwrap().is_none());

    // Healthy-only batches still advance the sequence normally.
    write_batch(&engine, "healthy-only", vec![("good", b"b")]);
    assert_eq!(engine.status().latest, before + 1);
}

#[test]
fn conditions_against_quarantined_families_are_rejected() {
    let root = Temp::new();
    let engine = open_engine(root.store());
    engine.create_family("bad").unwrap();
    engine.create_family("good").unwrap();
    write_batch(&engine, "seed", vec![("bad", b"k"), ("good", b"k")]);
    engine.flush("bad").unwrap();
    let bad_id = family_id(&engine, "bad");
    let table = table_paths(root.store(), bad_id).pop().unwrap();
    std::fs::remove_file(table).unwrap();
    engine.runs("bad", 0, 4, true).unwrap_err();

    // A condition (read) on the failed family rejects the batch even though
    // the write itself only targets a healthy family.
    let request = Request {
        token: Some("conditional".into()),
        checks: vec![Condition { family: "bad".into(), key: b"k".to_vec(), test: Test::Missing }],
        writes: vec![mutation("good", b"z", Some(b"z"))],
    };
    assert!(matches!(engine.commit(request), Err(Error::Quarantined(_))));
    assert!(engine.view().get("good", b"z").unwrap().is_none());

    // MULTIGET-style reads through a view fail per family, healthy stays live.
    assert!(matches!(engine.view().get("bad", b"k"), Err(Error::Quarantined(_))));
    assert!(engine.view().get("good", b"k").unwrap().is_some());
}

#[test]
fn quarantine_is_visible_immediately_across_threads_and_views() {
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    let root = Temp::new();
    let engine = Arc::new(open_engine(root.store()));
    engine.create_family("bad").unwrap();
    engine.create_family("good").unwrap();
    write_batch(&engine, "seed", vec![("bad", b"k"), ("good", b"k")]);
    engine.flush("bad").unwrap();
    let bad_id = family_id(&engine, "bad");

    // A view handed to another thread before the failure must start failing
    // the moment quarantine is recorded, with no reopen or refresh.
    let stale_view = engine.view();
    let reader = {
        let engine = engine.clone();
        thread::spawn(move || {
            for _ in 0..100 {
                if engine.view().get("bad", b"k").is_err() {
                    return true;
                }
                thread::sleep(Duration::from_millis(2));
            }
            false
        })
    };
    // Give the reader a couple of healthy reads first.
    thread::sleep(Duration::from_millis(20));
    let table = table_paths(root.store(), bad_id).pop().unwrap();
    std::fs::remove_file(table).unwrap();
    engine.runs("bad", 0, 4, true).unwrap_err();

    assert!(reader.join().unwrap(), "quarantine never became visible to reader thread");
    assert!(matches!(stale_view.get("bad", b"k"), Err(Error::Quarantined(_))));

    // Writers on other threads are rejected at once; healthy writes continue.
    let writer = {
        let engine = engine.clone();
        thread::spawn(move || {
            engine.commit(request("w", vec![mutation("bad", b"x", Some(b"x"))]))
        })
    };
    assert!(matches!(writer.join().unwrap(), Err(Error::Quarantined(_))));
    write_batch(&engine, "after", vec![("good", b"y")]);
}
