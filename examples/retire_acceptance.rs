//! End-to-end acceptance for column-family retirement + same-name recreation.
//!
//! Run with: cargo run --locked --offline --example retire_acceptance
//!
//! Exercises, in-process and across Engine reopenings:
//! * retired generation keeps its identity/tables and old pinned views read it;
//! * old subscriptions (family-id selection) drain complete cross-family batches
//!   and never follow the recreated generation;
//! * the recreated name is a fresh empty family with a new id and only receives
//!   new writes;
//! * the retirement survives reopen and deep WAL projection audit, including
//!   repeated retire/recreate cycles with recorded conditions on the reused name.

use cedarspan::batch::model::{Condition, Mutation, Request, Test};
use cedarspan::batch::{Engine, Options};
use cedarspan::feed::Start;
use cedarspan::recovery;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct Temp(PathBuf);

impl Temp {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "cedarspan-retire-accept-{label}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn put(family: &str, key: &[u8], value: &[u8]) -> Mutation {
    Mutation { family: family.to_owned(), key: key.to_vec(), value: Some(value.to_vec()) }
}

fn batch(token: &str, writes: Vec<Mutation>, checks: Vec<Condition>) -> Request {
    Request { token: Some(token.to_owned()), checks, writes }
}

fn assert_eq_bytes(actual: Option<&cedarspan::family::Cell>, seq: u64, value: Option<&[u8]>, what: &str) {
    let cell = actual.unwrap_or_else(|| panic!("{what}: missing cell"));
    assert_eq!(cell.seq, seq, "{what}: revision");
    assert_eq!(cell.value.as_deref(), value, "{what}: value");
}

fn scenario_recreate_isolation_and_feed() {
    let temp = Temp::new("isolation");
    let root = temp.path().to_owned();
    let old_view;
    {
        let engine = Engine::open(&root, Options::default()).unwrap();
        let old_id = engine.create_family("samples").unwrap();
        let offsets_id = engine.create_family("offsets").unwrap();
        assert_eq!((old_id, offsets_id), (1, 2));
        assert_eq!(engine.subscribe("oldwatch", &["samples".to_owned()], Start::After(0)).unwrap(), 0);

        let r1 = engine.commit(batch("b1", vec![
            put("samples", b"k1", b"v1"),
            put("offsets", b"o1", b"ov1"),
        ], vec![])).unwrap();
        assert_eq!(r1.seq, 1);
        let r2 = engine.commit(batch("b2", vec![
            put("samples", b"k2", b"v2"),
            put("offsets", b"o2", b"ov2"),
        ], vec![])).unwrap();
        assert_eq!(r2.seq, 2);
        let flushed = engine.flush("samples").unwrap();
        assert_eq!(flushed.through, 2);
        assert!(flushed.table.is_some());

        // A fixed reader pins the old generation before retirement.
        old_view = engine.view();
        assert_eq!(old_view.seq, 2);

        let retired_id = engine.retire_family("samples").unwrap();
        assert_eq!(retired_id, 1, "retire returns the old stable identity");

        // STATUS exposes the retired generation and no active `samples` binding.
        let status = engine.status();
        let retired = status.families.iter().find(|f| f.id == 1).unwrap();
        assert!(retired.retired && retired.retired_at == 2);
        assert!(status.families.iter().all(|f| !(f.name == "samples" && !f.retired)));

        // The pinned reader finishes the old data exactly as it was.
        assert_eq_bytes(old_view.get("samples", b"k1").unwrap().as_ref(), 1, Some(b"v1"), "pin k1");
        assert_eq_bytes(old_view.get("samples", b"k2").unwrap().as_ref(), 2, Some(b"v2"), "pin k2");
        let page = old_view.scan("samples", &Default::default(), 8).unwrap();
        assert_eq!(page.rows.len(), 2, "pinned scan sees both old rows");

        // The old subscription drains both old transactions, complete with the
        // other family's mutations in the same commit.
        let delivery = engine.poll("oldwatch", 8).unwrap();
        let pending = delivery.id.expect("old batches delivered");
        assert_eq!(delivery.through, 2);
        assert_eq!(delivery.commits.len(), 2);
        for commit in &delivery.commits {
            assert_eq!(commit.changes.len(), 2, "cross-family batch stays complete");
            let ids: Vec<u32> = commit.changes.iter().map(|c| c.family).collect();
            assert!(ids.contains(&1) && ids.contains(&2));
        }
        let ack = engine.confirm("oldwatch", pending).unwrap();
        assert_eq!(ack.cursor, 2);

        // Recreating the name allocates a fresh id and an empty generation.
        let new_id = engine.create_family("samples").unwrap();
        assert_eq!(new_id, 3, "id allocator never reuses identities");
        let current = engine.view();
        assert!(current.get("samples", b"k1").unwrap().is_none(), "new family has no old key k1");
        assert!(current.get("samples", b"k2").unwrap().is_none(), "new family has no old key k2");

        let r3 = engine.commit(batch("b3", vec![
            put("samples", b"knew", b"new"),
            put("offsets", b"o3", b"ov3"),
        ], vec![])).unwrap();
        assert_eq!(r3.seq, 3);
        let current = engine.view();
        assert_eq_bytes(current.get("samples", b"knew").unwrap().as_ref(), 3, Some(b"new"), "new write");
        assert!(current.get("samples", b"k1").unwrap().is_none());

        // The old pin remains on the old generation and cannot see new writes.
        assert_eq_bytes(old_view.get("samples", b"k1").unwrap().as_ref(), 1, Some(b"v1"), "old pin k1 after recreate");
        assert!(old_view.get("samples", b"knew").unwrap().is_none(), "old pin never sees new family key");

        // The old subscription (selection id 1) does not follow generation id 3:
        // the seq-3 cross-family commit is skipped and the cursor advances past it.
        let again = engine.poll("oldwatch", 8).unwrap();
        assert_eq!(again.id, None, "no new delivery for the old subscription");
        assert_eq!(again.commits.len(), 0);
        assert!(again.through >= 3, "filtered window advances through the new commit");

        let subs = engine.subscriptions();
        let sub = subs.iter().find(|s| s.name == "oldwatch").unwrap();
        assert_eq!(sub.families, vec!["samples".to_owned()], "SUBS still renders old identity name");

        drop(engine);
    }

    // Reopen: the retirement and the recreated generation are both durable.
    {
        let engine = Engine::open(&root, Options::default()).unwrap();
        let status = engine.status();
        let old = status.families.iter().find(|f| f.id == 1).unwrap();
        let new = status.families.iter().find(|f| f.id == 3).unwrap();
        assert!(old.retired && old.name == "samples" && old.retired_at == 2);
        assert!(!new.retired && new.name == "samples");
        assert!(status.families.iter().any(|f| f.id == 2 && f.name == "offsets"));

        let view = engine.view();
        let names: Vec<&str> = view.families().collect();
        assert_eq!(names, vec!["offsets", "samples"], "active namespace has one samples alias");
        assert!(view.get("samples", b"k1").unwrap().is_none());
        assert_eq_bytes(view.get("samples", b"knew").unwrap().as_ref(), 3, Some(b"new"), "new data survives reopen");

        // Confirmed old subscription stays at its position and delivers nothing new.
        let polled = engine.poll("oldwatch", 8).unwrap();
        assert_eq!(polled.id, None);
        assert_eq!(polled.commits.len(), 0);
        drop(engine);

        let inspection = recovery::inspect(&root, true).unwrap();
        assert_eq!(inspection.report.latest, 3);
        assert!(inspection.families.iter().any(|f| f.id == 1 && f.retired && f.name == "samples"));
        assert!(inspection.families.iter().any(|f| f.id == 3 && !f.retired));
    }
    println!("  scenario isolation+feed+reopen: OK");
}

fn scenario_pending_delivery_and_crash_reopen() {
    let temp = Temp::new("pending");
    let root = temp.path().to_owned();
    let pending_id;
    {
        let engine = Engine::open(&root, Options::default()).unwrap();
        assert_eq!(engine.create_family("samples").unwrap(), 1);
        engine.subscribe("watch", &["samples".to_owned()], Start::After(0)).unwrap();
        engine.commit(batch("b1", vec![put("samples", b"k", b"v")], vec![])).unwrap();
        assert_eq!(engine.retire_family("samples").unwrap(), 1);
        let delivery = engine.poll("watch", 4).unwrap();
        pending_id = delivery.id.expect("pending old delivery");
        assert_eq!(delivery.through, 1);
        assert_eq!(delivery.commits[0].seq, 1);
        // Deliberately do not ACK: the pending offer must survive reopening.
        drop(engine);
    }
    {
        let engine = Engine::open(&root, Options::default()).unwrap();
        // Retirement was effective: the name is absent from the live namespace.
        let view = engine.view();
        assert!(view.get("samples", b"k").is_err(), "retired name is not a live family after reopen");
        // The persisted pending delivery is returned identically.
        let redelivered = engine.poll("watch", 4).unwrap();
        assert_eq!(redelivered.id, Some(pending_id));
        assert_eq!(redelivered.through, 1);
        assert_eq!(redelivered.commits.len(), 1);
        assert_eq!(redelivered.commits[0].changes[0].family, 1);
        let ack = engine.confirm("watch", pending_id).unwrap();
        assert_eq!(ack.cursor, 1);
        // Recreate under the old name: fresh empty id, old data invisible.
        assert_eq!(engine.create_family("samples").unwrap(), 2);
        assert!(engine.view().get("samples", b"k").unwrap().is_none());
        engine.commit(batch("b2", vec![put("samples", b"new", b"x")], vec![])).unwrap();
        let empty = engine.poll("watch", 4).unwrap();
        assert_eq!(empty.id, None);
        assert_eq!(empty.commits.len(), 0);
        drop(engine);
        recovery::inspect(&root, true).unwrap();
    }
    println!("  scenario pending delivery across retirement reopen: OK");
}

fn scenario_repeated_cycles_with_conditions() {
    let temp = Temp::new("cycles");
    let root = temp.path().to_owned();
    let old_pin;
    {
        let engine = Engine::open(&root, Options::default()).unwrap();
        assert_eq!(engine.create_family("samples").unwrap(), 1);
        engine.subscribe("old", &["samples".to_owned()], Start::After(0)).unwrap();
        engine.commit(batch("c1", vec![put("samples", b"a", b"1")], vec![])).unwrap();
        engine.commit(batch("c2", vec![put("samples", b"b", b"2")], vec![
            Condition { family: "samples".into(), key: b"a".to_vec(), test: Test::Value(b"1".to_vec()) },
        ])).unwrap();
        engine.flush("samples").unwrap();
        old_pin = engine.view();
        engine.retire_family("samples").unwrap();

        assert_eq!(engine.create_family("samples").unwrap(), 2);
        engine.commit(batch("c3", vec![put("samples", b"nk", b"n1")], vec![])).unwrap();
        engine.commit(batch("c4", vec![put("samples", b"nk2", b"n2")], vec![
            Condition { family: "samples".into(), key: b"nk".to_vec(), test: Test::Value(b"n1".to_vec()) },
        ])).unwrap();
        engine.retire_family("samples").unwrap();

        assert_eq!(engine.create_family("samples").unwrap(), 3);
        engine.commit(batch("c5", vec![put("samples", b"fresh", b"z")], vec![])).unwrap();

        // The first pin still reads generation 1 despite two later name reuses.
        assert_eq_bytes(old_pin.get("samples", b"a").unwrap().as_ref(), 1, Some(b"1"), "cycle pin a");
        assert_eq_bytes(old_pin.get("samples", b"b").unwrap().as_ref(), 2, Some(b"2"), "cycle pin b");
        assert!(old_pin.get("samples", b"fresh").unwrap().is_none());

        // Old subscription drains only generation-1 commits.
        let d = engine.poll("old", 8).unwrap();
        let id = d.id.expect("old gen deliveries");
        assert_eq!(d.commits.iter().map(|c| c.seq).collect::<Vec<_>>(), vec![1, 2]);
        engine.confirm("old", id).unwrap();
        drop(engine);
    }
    {
        // Deep audit replays recorded conditions and must resolve the reused
        // name to the correct generation per commit era.
        let report = recovery::inspect(&root, true).unwrap();
        assert_eq!(report.report.latest, 5);
        assert_eq!(report.families.len(), 3, "three generations retained");
        let engine = Engine::open(&root, Options::default()).unwrap();
        let view = engine.view();
        assert_eq_bytes(view.get("samples", b"fresh").unwrap().as_ref(), 5, Some(b"z"), "latest gen");
        assert!(view.get("samples", b"a").unwrap().is_none());
        assert!(view.get("samples", b"nk").unwrap().is_none());
        let polled = engine.poll("old", 8).unwrap();
        assert_eq!(polled.id, None);
        drop(engine);
    }
    println!("  scenario repeated cycles with conditions and deep audit: OK");
}

fn main() {
    scenario_recreate_isolation_and_feed();
    scenario_pending_delivery_and_crash_reopen();
    scenario_repeated_cycles_with_conditions();
    println!("EXAMPLE retire_acceptance OK");
}
