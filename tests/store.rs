use cedarspan::batch::model::{Condition, Mutation, Request, Test};
use cedarspan::batch::{Engine, Options};
use cedarspan::family::range::{Direction, Range};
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
