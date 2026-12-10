# Cedarspan

Cedarspan is a single-node, Linux-only ordered storage engine. One durable commit can update several column families. Each family flushes independently to sorted files. Changefeed subscribers see the whole batch in commit order, including mutations in other families when any selected family matches.

## Run

The project uses Rust 1.91 and the standard library. Python 3 runs the public process checks.

```sh
cargo build --locked --offline --release
target/release/cedarspan serve --dir ./cedar-data --listen 127.0.0.1:7460
```

Send several commands over one connection with the client.

```sh
target/release/cedarspan script <<'EOF'
CREATE samples
CREATE offsets
SUBSCRIBE reader 0 samples
BATCH source-1 P:samples:61:6869 P:offsets:61:01
FLUSH samples
MULTIGET samples:61 offsets:61
POLL reader 4
ACK reader 1
QUIT
EOF
```

The database lives in the directory passed to `--dir`. Use a local Linux filesystem supporting directory sync, atomic rename and advisory file locking. A single service process owns the directory. The protocol is intended for a trusted local network. When using the container, publish the port to loopback or use an isolated network.

```sh
docker build --network none -t cedarspan .
docker run --rm -p 127.0.0.1:7460:7460 -v cedarspan-data:/data cedarspan
```

The base image names in the Dockerfile can be replaced with verified image digests using `RUST_IMAGE` and `RUN_IMAGE`. Mount a writable directory or volume for `/data`.

## Storage behavior

A prepare and its matching commit record share the same WAL segment. The service synchronizes the commit before exposing any batch changes or emitting a successful response. A reply lost after synchronization is resolved by retrying the same token and the identical request. A token used for a different request is rejected. Key conditions see the state before any operation in their own batch. Repeated operations on a key remain individually present in the feed, while reads return the final value.

Each column family publishes a separate flush frontier and an ordered set of sorted tables. A flush freezes just that family's current generation while fresh commits enter a new generation. Publication waits for the new table and manifest to reach disk. Compaction combines installed runs, keeping the latest revision and tombstones. Already-pinned read views hold immutable generations and stay consistent as files are retired. Sorted tables are loaded into memory on open. The WAL currently retains all segment files and provides the complete changefeed history and retry index.

Opening an existing directory verifies file identity, checksums, matching WAL records and subscription positions. Recovery cuts an incomplete final transaction suffix and discards tables that the manifest never published. A complete frame with an invalid checksum or a missing published table makes opening fail. Replayed changes above a family's own frontier are added to that family. The recovery operation does not infer a global frontier from any one family.

Polling persists the pending delivery before returning its identifier. Repeated polls return that delivery, even if the client asks for a different limit. An acknowledgment persists the subscriber's position before the response. Confirmed commits do not reappear for that subscription after restart. A client that may disconnect after performing a local side effect should deduplicate by delivery identity. The built-in `consume` client writes one durable spool file per delivery identity before it acknowledges and verifies that a retry for that identifier has the same contents.

## Operations

- `request -- COMMAND ARGS` sends one command. `script` preserves the same connection across commands. Both accept `--address IP:PORT`.
- `dump --page 256` prints a pinned sorted export and the observed commit sequence. `--families`, `--lower`, `--upper` and `--reverse` restrict the export.
- `consume --sub NAME --source SOURCE --out DIR` writes durable spooled deliveries. Keep the source name stable across process restarts and use a dedicated directory for each source and subscription.
- `serve --checkpoints DIR` enables `CHECKPOINT name`. The resulting directory is independently reopenable. Later writes in the source directory do not enter that checkpoint. An interrupted copy can leave `.name.staging` in the checkpoint root. Inspect and remove that staging directory once the copy is known to have stopped.
- `inspect --dir DIR --deep` checks files and independently reconstructs the installed projection from the WAL. `log --dir DIR` lists retained committed operations. `compare --left DIR --right DIR --require-prefix` checks that the left directory's commit history and family identities match a prefix of the right directory. These offline operations acquire the store's ownership lock.
- `repair --dir DIR --family NAME` rebuilds one column family whose manifest references a published table that is missing (or otherwise unreadable enough that the store will not open). It replays that family's complete committed history through its persisted frontier into one fresh sorted table, allocates a new table number, and atomically repoints only that family's manifest entry. The frontier is unchanged, so writes above it that were never flushed are replayed into the active generation on the next open. Other families' files, the WAL, `OWNER` and `SUBSCRIPTIONS` (including pending deliveries) are never modified. The command is safe to run again after an interruption or after success; `--dry-run` reports the diagnosis and projection counts without writing, `--all` repairs every broken family, and `--crash-at table-ready|manifest-sync` injects the same controlled exit boundaries used by the server. If the WAL history is not contiguous, checksum-valid and sufficient to cover the frontier, repair refuses with a `CORRUPT` error and leaves the directory untouched. `scripts/repair_check.py` exercises the full contract.
- Enable the background worker with `serve --maintain`. Use `AUTO STATUS`, `AUTO RUN`, `AUTO PAUSE`, `AUTO RESUME` and `AUTO CONFIG` to operate it. Policy changes are live and local to the process.
- To certify the public entry points in an isolated Linux container, run `sh scripts/verify.sh`. The check starts separate clients and uses real Linux files and process exits.

## Repairing a missing published table

If a `tables/f<id>-<number>.sst` file named by `MANIFEST` is lost, opening the store fails with `published table missing` (and so do `inspect`, `log` and `compare`, which load every published run). Stop any service owning the directory, then repair exactly the affected family:

```sh
target/release/cedarspan repair --dir ./cedar-data --family orders
target/release/cedarspan inspect --dir ./cedar-data --deep
target/release/cedarspan serve --dir ./cedar-data --listen 127.0.0.1:7460
```

The repair folds all committed `orders` mutations with sequence at or below the family frontier from the retained WAL (latest value per key, including tombstones) into a new `tables/f<id>-<new-number>.sst`, verifies it with the strict table decoder, and publishes a new `MANIFEST` generation whose `orders` entry lists only that rebuilt run. The old superseded runs of that family become unreferenced and are retired by the next engine open, exactly like interrupted-flush orphans. Commits above the preserved frontier (the family's unflushed writes) are replayed into the active generation when the service reopens. Subscription positions and pending deliveries are read from `SUBSCRIPTIONS` and remain valid; a pending delivery keeps its identity and contents.

The write sequence is staging under `.cedar-repair/`, atomic rename into `tables/`, strict re-read verification, then atomic `MANIFEST` replacement; each boundary is crash-safe and the operation is deterministic on retry (a crashed attempt leaves only an unreferenced table or scratch that the next run overwrites). Run with `--dry-run` first to see the missing descriptors and rebuild counts. If the WAL cannot prove the complete history (missing segment, sequence gap, bad frame checksum, or frontier beyond the WAL end), repair exits non-zero before creating anything and the original directory is unchanged. A running service holds `OWNER`; repair then fails with `BUSY` rather than contending for the directory.

[Protocol and file formats](PROTOCOL.md)
