use cedarspan::batch::model::{Mutation, Request};
use cedarspan::batch::{Engine, Options};
use cedarspan::handoff::{MAX_PAGE_ROWS, MAX_TAIL};
use cedarspan::{Error, Seq};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static NEXT: AtomicU64 = AtomicU64::new(0);

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "cedarspan-handoff-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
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

fn request(token: &str, writes: Vec<Mutation>) -> Request {
    Request { token: Some(token.into()), checks: Vec::new(), writes }
}

type SnapshotRows = Vec<(Vec<u8>, Seq, Option<Vec<u8>>)>;

fn export_snapshot(engine: &Engine, id: &str, family: &str, base: Seq, page_limit: usize) -> SnapshotRows {
    let mut rows = Vec::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let page = engine.handoff_page(id, family, after.clone(), page_limit).unwrap();
        assert_eq!(page.id, id);
        assert_eq!(page.base, base);
        assert_eq!(page.family, family);
        assert!(page.rows.len() <= page_limit);
        for row in &page.rows {
            rows.push((row.key.clone(), row.seq, row.value.clone()));
        }
        if !page.more {
            break;
        }
        assert!(!page.rows.is_empty());
        after = page.rows.last().map(|row| row.key.clone());
    }
    rows
}

fn drain_tail(engine: &Engine, id: &str) -> Vec<Seq> {
    let mut seen = Vec::new();
    loop {
        let delivery = engine.handoff_poll(id, MAX_TAIL).unwrap();
        let Some(delivery_id) = delivery.id else {
            assert_eq!(delivery.through, delivery.observed);
            break;
        };
        for commit in &delivery.commits {
            seen.push(commit.seq);
        }
        let ack = engine.handoff_ack(id, delivery_id).unwrap();
        assert_eq!(ack.cursor, delivery.through);
        let duplicate = engine.handoff_ack(id, delivery_id).unwrap();
        assert!(duplicate.duplicate);
        assert_eq!(duplicate.cursor, delivery.through);
    }
    seen
}

#[test]
fn snapshot_tail_and_restart_resume_identity() {
    let root = Temp::new();
    let base_snapshot_a: SnapshotRows;
    let base_snapshot_b: SnapshotRows;
    let pending_delivery: u64;
    let pending_sequences: Vec<Seq>;

    {
        let engine = Engine::open(root.path(), Options::default()).unwrap();
        engine.create_family("a").unwrap();
        engine.create_family("b").unwrap();
        engine.create_family("c").unwrap();

        // Pinned position candidate: three commits, the first two cross families.
        engine.commit(request("h0", vec![
            mutation("a", b"k1", Some(b"v1")),
            mutation("b", b"k1", Some(b"v1")),
        ])).unwrap();
        engine.commit(request("h1", vec![
            mutation("a", b"k2", Some(b"v2")),
            mutation("b", b"k1", None),
        ])).unwrap();
        engine.commit(request("h2", vec![mutation("c", b"z", Some(b"c1"))])).unwrap();

        // Churn physical runs so the snapshot cannot be served from a live view.
        engine.flush("a").unwrap();
        engine.flush("b").unwrap();
        engine.compact("a").unwrap();

        let begin = engine.handoff_begin("h1", &["b".into(), "a".into()]).unwrap();
        assert_eq!(begin.base, 3);
        assert!(!begin.duplicate);
        assert_eq!(begin.families, vec!["a".to_owned(), "b".to_owned()]);
        // a: two live rows; b: one tombstone (the put at seq 1 is superseded).
        assert_eq!(begin.rows, 3);

        base_snapshot_a = export_snapshot(&engine, "h1", "a", 3, 2);
        base_snapshot_b = export_snapshot(&engine, "h1", "b", 3, 2);
        assert_eq!(base_snapshot_a, vec![
            (b"k1".to_vec(), 1, Some(b"v1".to_vec())),
            (b"k2".to_vec(), 2, Some(b"v2".to_vec())),
        ]);
        assert_eq!(base_snapshot_b, vec![(b"k1".to_vec(), 2, None)]);

        // Receipt is stable and idempotent.
        let done = engine.handoff_complete("h1").unwrap();
        assert_eq!(done.base, 3);
        assert_eq!(done.rows, 3);
        assert!(!done.duplicate);
        assert!(engine.handoff_complete("h1").unwrap().duplicate);

        // Commits after the pinned position, including cross-family batches.
        engine.commit(request("p0", vec![
            mutation("a", b"k1", Some(b"v10")),
            mutation("b", b"k1", Some(b"v10")),
        ])).unwrap();
        engine.commit(request("p1", vec![mutation("a", b"k3", Some(b"v3"))])).unwrap();
        engine.commit(request("p2", vec![mutation("c", b"q", Some(b"c2"))])).unwrap();
        engine.commit(request("p3", vec![
            mutation("b", b"k2", Some(b"b2")),
            mutation("a", b"k2", None),
        ])).unwrap();
        engine.flush("a").unwrap();
        engine.flush("b").unwrap();
        engine.compact("b").unwrap();

        // Small poll window: offer 1 carries exactly sequences 4 and 5 as whole
        // commits; the c-only commit at 6 only advances the scan boundary.
        let first = engine.handoff_poll("h1", 2).unwrap();
        let first_id = first.id.expect("delivery offered");
        assert_eq!(first_id, 1);
        assert_eq!(first.through, 6);
        assert_eq!(first.observed, 7);
        assert_eq!(first.commits.iter().map(|c| c.seq).collect::<Vec<_>>(), vec![4, 5]);
        assert_eq!(first.commits[0].changes.len(), 2, "cross-family batch stays whole");
        assert!(first.commits[0].changes.iter().any(|c| c.family == 1));
        assert!(first.commits[0].changes.iter().any(|c| c.family == 2));

        // A repeated poll while pending replays the identical offer.
        let replay = engine.handoff_poll("h1", 1).unwrap();
        assert_eq!(replay.id, Some(first_id));
        assert_eq!(replay.commits.len(), 2);

        let ack = engine.handoff_ack("h1", first_id).unwrap();
        assert_eq!(ack.cursor, 6);
        assert!(!ack.duplicate);
        assert!(engine.handoff_ack("h1", first_id).unwrap().duplicate);

        // Offer 2 (sequence 7) is deliberately left pending across restart.
        let second = engine.handoff_poll("h1", 2).unwrap();
        pending_delivery = second.id.expect("second delivery");
        pending_sequences = second.commits.iter().map(|c| c.seq).collect();
        assert_eq!(pending_sequences, vec![7]);
        assert_eq!(second.through, 7);
    }

    // Service restart: the same identity resumes from the persisted base and
    // the persisted pending delivery; the snapshot is rebuilt from the WAL.
    let engine = Engine::open(root.path(), Options::default()).unwrap();
    let resumed = engine.handoff_begin("h1", &["a".into(), "b".into()]).unwrap();
    assert!(resumed.duplicate);
    assert_eq!(resumed.base, 3);
    assert_eq!(resumed.rows, 3);
    assert_eq!(resumed.families, vec!["a".to_owned(), "b".to_owned()]);

    assert_eq!(export_snapshot(&engine, "h1", "a", 3, 1), base_snapshot_a);
    assert_eq!(export_snapshot(&engine, "h1", "b", 3, 1), base_snapshot_b);

    let pending = engine.handoff_poll("h1", 8).unwrap();
    assert_eq!(pending.id, Some(pending_delivery));
    assert_eq!(pending.commits.iter().map(|c| c.seq).collect::<Vec<_>>(), pending_sequences);
    assert_eq!(engine.handoff_ack("h1", pending_delivery).unwrap().cursor, 7);

    // Drain the rest (nothing after 7) and verify the merged projection equals
    // the online engine's final cells for both exported families.
    assert_eq!(drain_tail(&engine, "h1"), Vec::<Seq>::new());
    let view = engine.view();
    let cell = |family: &str, key: &[u8]| view.get(family, key).unwrap();
    assert_eq!(cell("a", b"k1").map(|c| (c.seq, c.value)), Some((4, Some(b"v10".to_vec()))));
    assert_eq!(cell("a", b"k2").map(|c| (c.seq, c.value)), Some((7, None)));
    assert_eq!(cell("a", b"k3").map(|c| (c.seq, c.value)), Some((5, Some(b"v3".to_vec()))));
    assert_eq!(cell("b", b"k1").map(|c| (c.seq, c.value)), Some((4, Some(b"v10".to_vec()))));
    assert_eq!(cell("b", b"k2").map(|c| (c.seq, c.value)), Some((7, Some(b"b2".to_vec()))));

    let list = engine.handoff_list();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].id, "h1");
    assert!(list[0].complete);
    assert_eq!(list[0].cursor, 7);
}

#[test]
fn handoff_identity_selection_and_argument_rules() {
    let root = Temp::new();
    let engine = Engine::open(root.path(), Options::default()).unwrap();
    engine.create_family("a").unwrap();
    engine.create_family("b").unwrap();
    engine.commit(request("seed", vec![mutation("a", b"k", Some(b"v"))])).unwrap();

    // An empty selection on a store with families means all of them.
    let all = engine.handoff_begin("all", &[]).unwrap();
    assert_eq!(all.families, vec!["a".to_owned(), "b".to_owned()]);
    assert_eq!(all.base, 1);

    let first = engine.handoff_begin("h", &["a".into()]).unwrap();
    assert!(!first.duplicate);
    assert_eq!(first.families, vec!["a".to_owned()]);
    assert!(engine.handoff_begin("h", &["a".into()]).unwrap().duplicate);

    // Same identity, different selection is a conflict, not a second snapshot.
    assert!(matches!(
        engine.handoff_begin("h", &["b".into()]),
        Err(Error::Conflict(_))
    ));
    // Unknown family in the selector.
    assert!(matches!(
        engine.handoff_begin("h2", &["nope".into()]),
        Err(Error::Missing(_))
    ));
    // Invalid identity.
    assert!(matches!(engine.handoff_begin("bad id", &["a".into()]), Err(Error::Invalid(_))));

    // Unknown handoff and family outside the selection.
    assert!(matches!(engine.handoff_page("ghost", "a", None, 16), Err(Error::Missing(_))));
    assert!(matches!(engine.handoff_page("h", "b", None, 16), Err(Error::Missing(_))));
    assert!(matches!(engine.handoff_page("h", "a", None, 0), Err(Error::Invalid(_))));
    assert!(matches!(engine.handoff_page("h", "a", None, MAX_PAGE_ROWS + 1), Err(Error::Invalid(_))));
    assert!(matches!(engine.handoff_poll("h", 0), Err(Error::Invalid(_))));
    assert!(matches!(engine.handoff_poll("h", MAX_TAIL + 1), Err(Error::Invalid(_))));
    assert!(matches!(engine.handoff_ack("h", 0), Err(Error::Invalid(_))));
    assert!(matches!(engine.handoff_ack("h", 42), Err(Error::Conflict(_))));
    assert!(matches!(engine.handoff_complete("ghost"), Err(Error::Missing(_))));

    // A brand-new empty store cannot hand off an empty family set.
    let empty = Temp::new();
    let empty_engine = Engine::open(empty.path(), Options::default()).unwrap();
    assert!(matches!(empty_engine.handoff_begin("none", &[]), Err(Error::Invalid(_))));
}

#[test]
fn snapshot_pages_cover_large_and_empty_cells_exactly_once() {
    let root = Temp::new();
    let engine = Engine::open(root.path(), Options::default()).unwrap();
    engine.create_family("big").unwrap();
    // 240 rows of ~4 KiB each (~960 KiB) spread over three legal batches; the
    // 480 KiB page byte budget, not the row limit, must drive pagination.
    for chunk in 0..3u32 {
        let mut writes = Vec::new();
        for i in (chunk * 80)..((chunk + 1) * 80) {
            let key = format!("k{i:04}").into_bytes();
            let value = vec![b'x'; 4096];
            writes.push(mutation("big", &key, Some(&value)));
        }
        engine.commit(request(&format!("big-batch-{chunk}"), writes)).unwrap();
    }
    // An empty value and a tombstone sort before the zero-padded keys.
    engine.commit(request("big-edge", vec![
        mutation("big", b"k-empty", Some(b"")),
        mutation("big", b"k-zzz-delete", None),
    ])).unwrap();
    let begin = engine.handoff_begin("big", &["big".into()]).unwrap();
    assert_eq!(begin.base, 4);
    assert_eq!(begin.rows, 242);

    let mut collected = SnapshotRows::new();
    let mut after: Option<Vec<u8>> = None;
    let mut pages = 0;
    loop {
        let page = engine.handoff_page("big", "big", after.clone(), MAX_PAGE_ROWS).unwrap();
        pages += 1;
        assert!(page.rows.len() <= MAX_PAGE_ROWS);
        let mut last_key = None;
        for row in page.rows {
            last_key = Some(row.key.clone());
            collected.push((row.key, row.seq, row.value));
        }
        if !page.more {
            break;
        }
        assert!(last_key.is_some());
        after = last_key;
    }
    assert!(pages >= 3, "byte budget should force several pages, got {pages}");
    assert_eq!(collected.len(), 242);
    // Strictly increasing keys, exactly the committed final cells.
    for window in collected.windows(2) {
        assert!(window[0].0 < window[1].0);
    }
    let by_key: std::collections::BTreeMap<Vec<u8>, (Seq, Option<Vec<u8>>)> =
        collected.into_iter().map(|(k, s, v)| (k, (s, v))).collect();
    assert_eq!(by_key[b"k0000".as_slice()].1.as_ref().unwrap().len(), 4096);
    assert_eq!(by_key[b"k0239".as_slice()].1.as_ref().unwrap().len(), 4096);
    assert_eq!(by_key[b"k-empty".as_slice()], (4, Some(Vec::new())));
    assert_eq!(by_key[b"k-zzz-delete".as_slice()], (4, None));

    // Repeat a middle cursor and confirm the page is byte-identical/repeatable.
    let cursor = b"k0100".to_vec();
    let first = engine.handoff_page("big", "big", Some(cursor.clone()), 4).unwrap();
    let second = engine.handoff_page("big", "big", Some(cursor), 4).unwrap();
    assert_eq!(first.rows, second.rows);
    assert_eq!(first.rows[0].key, b"k0101");
}

#[test]
fn writers_keep_committing_while_snapshot_pages_export() {
    let root = Temp::new();
    let engine = Arc::new(Engine::open(root.path(), Options::default()).unwrap());
    engine.create_family("a").unwrap();
    engine.create_family("b").unwrap();
    engine.commit(request("base", vec![
        mutation("a", b"base", Some(b"0")),
        mutation("b", b"base", Some(b"0")),
    ])).unwrap();
    let begin = engine.handoff_begin("race", &["a".into(), "b".into()]).unwrap();
    assert_eq!(begin.base, 1);

    let writer_engine = engine.clone();
    let writer = std::thread::spawn(move || {
        let mut seqs = Vec::new();
        for i in 0..24u32 {
            let token = format!("w{i}");
            let batch = request(&token, vec![
                mutation("a", format!("k{i}").as_bytes(), Some(format!("a{i}").as_bytes())),
                mutation("b", format!("k{i}").as_bytes(), Some(format!("b{i}").as_bytes())),
            ]);
            let receipt = writer_engine.commit(batch).unwrap();
            assert!(!receipt.duplicate);
            seqs.push(receipt.seq);
        }
        seqs
    });

    // Page the frozen snapshot repeatedly with tiny pages while writers run.
    for _ in 0..8 {
        let page_a = engine.handoff_page("race", "a", None, 1).unwrap();
        assert_eq!(page_a.base, 1);
        assert!(page_a.rows.iter().all(|row| row.key == b"base"));
        let page_b = engine.handoff_page("race", "b", None, 1).unwrap();
        assert_eq!(page_b.base, 1);
        assert!(page_b.rows.iter().all(|row| row.key == b"base"));
    }

    let seqs = writer.join().unwrap();
    assert_eq!(seqs, (2..=25).collect::<Vec<_>>());

    // The identity still resolves to the original snapshot position and rows.
    let resumed = engine.handoff_begin("race", &["a".into(), "b".into()]).unwrap();
    assert!(resumed.duplicate);
    assert_eq!(resumed.base, 1);
    assert_eq!(resumed.rows, 2);
}
