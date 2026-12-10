use cedarspan::batch::model::{Condition, Mutation, Request, Test};
use cedarspan::batch::{Engine, Options};
use cedarspan::family::range::{Direction, Range};
use cedarspan::feed::Start;
use cedarspan::recovery::control::{Control, Stage};
use cedarspan::{Error, recovery};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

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

fn sequences(page: &cedarspan::batch::HistoryPage) -> Vec<u64> {
    page.commits.iter().map(|commit| commit.seq).collect()
}

#[test]
fn history_pages_hold_one_published_cutoff() {
    let root = Temp::new();
    let engine = Engine::open(root.store(), Options::default()).unwrap();
    engine.create_family("a").unwrap();
    engine.create_family("b").unwrap();
    engine.commit(request("t1", vec![
        mutation("a", b"k1", Some(b"1")),
        mutation("b", b"k1", Some(b"1")),
    ])).unwrap();
    engine.commit(request("t2", vec![mutation("a", b"k2", Some(b"2"))])).unwrap();
    engine.commit(request("t3", vec![mutation("b", b"k3", Some(b"3"))])).unwrap();

    // The first page pins the cutoff at the currently published sequence.
    let first = engine.history(0, None, &[], 2).unwrap();
    assert_eq!((first.after, first.through, first.observed), (2, 3, 3));
    assert!(first.more);
    assert_eq!(sequences(&first), [1, 2]);

    // A new commit, a segment roll and a family flush during the same run.
    engine.commit(request("t4", vec![mutation("a", b"k4", Some(b"4"))])).unwrap();
    engine.flush("a").unwrap();

    // The pinned cutoff does not move and the newer commit stays out.
    let second = engine.history(first.after, Some(first.through), &[], 2).unwrap();
    assert_eq!((second.after, second.through, second.observed), (3, 3, 4));
    assert!(!second.more);
    assert_eq!(sequences(&second), [3]);

    // A family selection returns complete cross-family batches.
    let filtered = engine.history(0, Some(3), &["b".into()], 10).unwrap();
    assert_eq!(sequences(&filtered), [1, 3]);
    assert_eq!(filtered.commits[0].request.writes.len(), 2);
    assert!(!filtered.more);

    // A window pinned later observes the commit made after the first run.
    let grown = engine.history(3, None, &[], 10).unwrap();
    assert_eq!((grown.through, grown.observed), (4, 4));
    assert_eq!(sequences(&grown), [4]);

    assert!(matches!(engine.history(5, None, &[], 1), Err(Error::Invalid(_))));
    assert!(matches!(engine.history(2, Some(1), &[], 1), Err(Error::Invalid(_))));
    assert!(matches!(engine.history(0, None, &[], 0), Err(Error::Invalid(_))));
    assert!(matches!(engine.history(0, None, &["nope".into()], 1), Err(Error::Missing(_))));
}

#[test]
fn history_hides_commits_not_yet_published() {
    let root = Temp::new();
    let control = Control::new(None, Some("wal-sync:2".parse().unwrap())).unwrap();
    let engine = Engine::open(root.store(), Options { control, ..Options::default() }).unwrap();
    engine.create_family("a").unwrap();
    engine.commit(request("t1", vec![mutation("a", b"k", Some(b"1"))])).unwrap();
    std::thread::scope(|scope| {
        let pending = scope.spawn(|| {
            engine.commit(request("t2", vec![mutation("a", b"k", Some(b"2"))]))
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        while engine.control.paused_at() != Some(Stage::WalSync) {
            assert!(Instant::now() < deadline, "commit did not pause at wal-sync");
            std::thread::sleep(Duration::from_millis(1));
        }
        // The second batch is synced in the WAL but not yet published.
        let page = engine.history(0, None, &[], 10).unwrap();
        assert_eq!((page.through, page.observed), (1, 1));
        assert_eq!(sequences(&page), [1]);
        assert!(!page.more);
        assert_eq!(engine.history(2, None, &[], 1).unwrap_err().code(), "INVALID");
        engine.control.resume();
        assert_eq!(pending.join().unwrap().unwrap().seq, 2);
    });
    let page = engine.history(0, None, &[], 10).unwrap();
    assert_eq!((page.through, page.observed), (2, 2));
    assert_eq!(sequences(&page), [1, 2]);
}
