use cedarspan::batch::model::{Mutation, Request};
use cedarspan::batch::{Engine, Options};
use cedarspan::feed::Start;
use cedarspan::recovery::control::Control;
use cedarspan::recovery::repair_family;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "cedarspan-repair-it-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn mutation(family: &str, key: &[u8], value: Option<&[u8]>) -> Mutation {
    Mutation {
        family: family.into(),
        key: key.to_vec(),
        value: value.map(<[u8]>::to_vec),
    }
}

#[test]
fn repair_rebuilds_family_and_preserves_pending_feed() {
    let root = Temp::new();
    let pending_id;
    {
        let engine = Engine::open(&root.0, Options::default()).unwrap();
        engine.create_family("orders").unwrap();
        engine.create_family("payments").unwrap();
        engine.subscribe("reader", &["orders".to_owned()], Start::After(0)).unwrap();
        engine
            .commit(Request {
                token: Some("a".into()),
                checks: Vec::new(),
                writes: vec![
                    mutation("orders", b"k1", Some(b"v1")),
                    mutation("payments", b"p1", Some(b"pay-1")),
                ],
            })
            .unwrap();
        engine.flush("orders").unwrap();
        engine
            .commit(Request {
                token: Some("b".into()),
                checks: Vec::new(),
                writes: vec![
                    mutation("orders", b"k1", None),
                    mutation("orders", b"k2", Some(b"v2")),
                ],
            })
            .unwrap();
        engine.flush("orders").unwrap();
        engine
            .commit(Request {
                token: Some("c".into()),
                checks: Vec::new(),
                writes: vec![
                    mutation("orders", b"k3", Some(b"v3")),
                    mutation("orders", b"k2", None),
                ],
            })
            .unwrap();
        pending_id = engine.poll("reader", 8).unwrap().id.unwrap();
    }

    // Remove every published table of the affected family (two flush runs).
    let table_dir = root.0.join("tables");
    for entry in std::fs::read_dir(&table_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.file_name().unwrap().to_string_lossy().starts_with("f00000001-") {
            std::fs::remove_file(path).unwrap();
        }
    }

    let outcome = repair_family(&root.0, "orders", &Control::default()).unwrap();
    assert!(!outcome.already_healthy);
    assert_eq!(outcome.frontier, 2);
    assert_eq!(outcome.tail_changes, 2);
    assert_eq!(outcome.rows, 2);
    assert_eq!(outcome.tombstones, 1);

    // The repaired directory passes the strict deep projection audit.
    let inspection = cedarspan::recovery::inspect(&root.0, true).unwrap();
    assert_eq!(inspection.report.latest, 3);

    // Reopen: rebuilt landed projection plus the unflushed tail.
    let engine = Engine::open(&root.0, Options::default()).unwrap();
    let view = engine.view();
    assert!(view.get("orders", b"k1").unwrap().is_some_and(|cell| cell.value.is_none()));
    assert!(view.get("orders", b"k2").unwrap().is_some_and(|cell| cell.value.is_none()));
    assert_eq!(view.get("orders", b"k3").unwrap().unwrap().value.as_deref(), Some(&b"v3"[..]));
    // The other family's files and state were never touched.
    assert_eq!(view.get("payments", b"p1").unwrap().unwrap().value.as_deref(), Some(&b"pay-1"[..]));
    // The pending subscription page survived with its original identity.
    let redelivery = engine.poll("reader", 8).unwrap();
    assert_eq!(redelivery.id, Some(pending_id));
    assert_eq!(redelivery.commits.len(), 3);
    engine.confirm("reader", pending_id).unwrap();
    drop(engine);

    // Retrying the repair on the now-healthy directory is a no-op success.
    let retry = repair_family(&root.0, "orders", &Control::default()).unwrap();
    assert!(retry.already_healthy);
}

#[test]
fn repair_refuses_unknown_family_without_changes() {
    let root = Temp::new();
    {
        let engine = Engine::open(&root.0, Options::default()).unwrap();
        engine.create_family("orders").unwrap();
        engine
            .commit(Request {
                token: Some("t".into()),
                checks: Vec::new(),
                writes: vec![mutation("orders", b"k", Some(b"v"))],
            })
            .unwrap();
        engine.flush("orders").unwrap();
    }
    let manifest = std::fs::read(root.0.join("MANIFEST")).unwrap();
    let error = repair_family(&root.0, "missing", &Control::default()).unwrap_err();
    assert!(matches!(error, cedarspan::Error::Missing(_)));
    assert_eq!(std::fs::read(root.0.join("MANIFEST")).unwrap(), manifest);
}
