use cedarspan::batch::model::{Condition, Mutation, Prior, Request, Test};
use cedarspan::batch::{Engine, Options};
use cedarspan::family::range::{Direction, Range};
use cedarspan::feed::Start;
use cedarspan::{Error, Seq, recovery};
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

fn priors(engine: &Engine, sub: &str, limit: usize) -> Vec<(Seq, Vec<(String, Vec<u8>, Option<Vec<u8>>, Prior)>)> {
    let delivery = engine.poll(sub, limit).unwrap();
    delivery.commits.iter().map(|commit| {
        let rows = commit.request.writes.iter().zip(&commit.changes).map(|(write, change)| {
            (write.family.clone(), change.key.clone(), change.value.clone(), change.prior.clone())
        }).collect();
        (commit.seq, rows)
    }).collect()
}

#[test]
fn delivery_before_images_distinguish_states_and_repeats() {
    let root = Temp::new();
    let engine = Engine::open(root.store(), Options::default()).unwrap();
    engine.create_family("red").unwrap();
    engine.create_family("blue").unwrap();
    engine.subscribe("reader", &[], Start::After(0)).unwrap();
    let empty = Some(Vec::new());
    // Cross-family commit: brand-new key in red, brand-new key in blue.
    engine.commit(request("one", vec![
        mutation("red", b"a", Some(b"1")),
        mutation("blue", b"b", Some(b"2")),
    ])).unwrap();
    // Repeated key in one batch: put, put, delete, put. Also exercise empty bytes
    // versus tombstone versus absence.
    engine.commit(request("two", vec![
        mutation("red", b"a", Some(b"x")),
        mutation("red", b"a", Some(b"y")),
        mutation("red", b"a", None),
        mutation("red", b"c", empty.as_deref()),
        mutation("blue", b"b", None),
    ])).unwrap();
    let receipt = engine.commit(request("three", vec![
        mutation("red", b"a", Some(b"z")),
        mutation("red", b"c", None),
    ])).unwrap();
    assert_eq!(receipt.seq, 3);

    let commits = priors(&engine, "reader", 8);
    // Commit 1: both keys never existed.
    let one = &commits[0].1;
    assert_eq!(one.iter().map(|row| row.3.clone()).collect::<Vec<_>>(), vec![Prior::Absent, Prior::Absent]);
    // Commit 2: first put sees committed value; later repeats chain through the batch.
    let two = &commits[1].1;
    assert_eq!(two[0].3, Prior::Value(Some(b"1".to_vec())));
    assert_eq!(two[1].3, Prior::Value(Some(b"x".to_vec())));
    assert_eq!(two[2].3, Prior::Value(Some(b"y".to_vec())));
    assert_eq!(two[2].2, None);
    // Empty bytes is present, not absent and not a tombstone.
    assert_eq!(two[3].3, Prior::Absent);
    assert_eq!(two[3].2, empty);
    assert_eq!(two[4].3, Prior::Value(Some(b"2".to_vec())));
    // Deleting a key that only holds empty bytes reports those bytes as the prior.
    assert_eq!(commits[2].1[1].3, Prior::Value(empty.clone()));
    // Commit 3 re-creates `a` after commit 2 left it as a tombstone.
    assert_eq!(commits[2].1[0].3, Prior::Value(None));
    assert_eq!(commits[2].1[0].2, Some(b"z".to_vec()));
}

#[test]
fn before_images_survive_flush_compaction_and_reopen() {
    let root = Temp::new();
    let empty = Some(Vec::new());
    let batch_one = request("one", vec![
        mutation("red", b"k", Some(b"1")),
        mutation("blue", b"k", Some(b"2")),
        mutation("red", b"e", empty.as_deref()),
    ]);
    let batch_two = request("two", vec![
        mutation("red", b"k", Some(b"3")),
        mutation("red", b"k", None),
        mutation("blue", b"k", None),
    ]);
    let live;
    {
        let engine = Engine::open(root.store(), Options::default()).unwrap();
        engine.create_family("red").unwrap();
        engine.create_family("blue").unwrap();
        engine.subscribe("reader", &[], Start::After(0)).unwrap();
        engine.commit(batch_one.clone()).unwrap();
        engine.commit(batch_two.clone()).unwrap();
        live = priors(&engine, "reader", 8);
    }
    // Reopen, then flush/compact one family out of order, and re-read the same
    // history. The before-images must be byte-for-byte identical.
    let engine = Engine::open(root.store(), Options::default()).unwrap();
    let renamed = priors(&engine, "reader", 8);
    assert_eq!(live, renamed);
    engine.flush("blue").unwrap();
    let after_blue = priors(&engine, "reader", 8);
    assert_eq!(live, after_blue);
    engine.flush("red").unwrap();
    let after_red = priors(&engine, "reader", 8);
    assert_eq!(live, after_red);
    engine.compact("red").unwrap();
    let after_compact = priors(&engine, "reader", 8);
    assert_eq!(live, after_compact);

    // A pending delivery keeps identical contents across a reopen.
    let id = engine.poll("reader", 8).unwrap().id.unwrap();
    let pending = priors(&engine, "reader", 8);
    drop(engine);
    let engine = Engine::open(root.store(), Options::default()).unwrap();
    assert_eq!(engine.poll("reader", 8).unwrap().id, Some(id));
    assert_eq!(priors(&engine, "reader", 8), pending);
}
