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

## Handoff bootstrap

A new consumer that needs a consistent starting image plus the live change stream uses a **handoff identity**. `HANDOFF BEGIN name a,b` (or `*`) pins one commit sequence `base` shared by every selected family and persists the identity with the selection. The server then serves the exact projection at `base` (including tombstones) through repeatable, cursor-paged `HANDOFF PAGE` requests; writers keep committing throughout, and later flushes or compactions cannot move the snapshot because it is reconstructed from the retained WAL at the recorded `base` after a restart. `HANDOFF DONE` returns the stable snapshot receipt. `HANDOFF POLL`/`HANDOFF ACK` then deliver complete commits after `base` that touch a selected family as whole cross-family batches, with the same durable pending-offer and duplicate-ack semantics as subscriptions.

If the export connection drops, the service restarts, or the `DONE`/`ACK` reply is lost, retrying with the same handoff identity returns the original `base`, row count and selection (`duplicate=1`); snapshot pages resume from the consumer's last exclusive key cursor and the tail resumes from the persisted cursor or pending delivery. Merging the snapshot cells with the acknowledged tail transactions in commit order reproduces the online database for the selected families.

The built-in client performs the whole flow and can verify the merge against a freshly pinned live scan:

```sh
target/release/cedarspan handoff --address 127.0.0.1:7460 --id reader-42 \
  --out ./reader-42-spool --families samples,offsets --page 256 --tail 16 --verify
```

It writes a `handoff.meta` binding and one durable `delivery-<id>.log` spool per tail delivery before acknowledging, replays that spool if the client process is restarted with the same `--out`, and prints `HANDOFF_OK ... verified=1` only when every merged cell (revisions and tombstones included) matches the live view. The process-level certificate for interruption, restart and lost-receipt recovery is `python3 -B scripts/handoff_check.py --bin target/release/cedarspan` (also run by `scripts/verify.sh`).

## Operations

- `request -- COMMAND ARGS` sends one command. `script` preserves the same connection across commands. Both accept `--address IP:PORT`.
- `dump --page 256` prints a pinned sorted export and the observed commit sequence. `--families`, `--lower`, `--upper` and `--reverse` restrict the export.
- `consume --sub NAME --source SOURCE --out DIR` writes durable spooled deliveries. Keep the source name stable across process restarts and use a dedicated directory for each source and subscription.
- `handoff --id NAME [--out DIR] [--families LIST] [--page N] [--tail N] [--wait-ms N] [--cycles N] [--verify]` exports a consistent multi-family snapshot under one durable handoff identity, drains the complete-batch tail and optionally verifies the merged projection against the live store. Use a dedicated `--out` directory per handoff identity.
- `serve --checkpoints DIR` enables `CHECKPOINT name`. The resulting directory is independently reopenable. Later writes in the source directory do not enter that checkpoint. An interrupted copy can leave `.name.staging` in the checkpoint root. Inspect and remove that staging directory once the copy is known to have stopped.
- `inspect --dir DIR --deep` checks files and independently reconstructs the installed projection from the WAL. `log --dir DIR` lists retained committed operations. `compare --left DIR --right DIR --require-prefix` checks that the left directory's commit history and family identities match a prefix of the right directory. These offline operations acquire the store's ownership lock.
- Enable the background worker with `serve --maintain`. Use `AUTO STATUS`, `AUTO RUN`, `AUTO PAUSE`, `AUTO RESUME` and `AUTO CONFIG` to operate it. Policy changes are live and local to the process.
- To certify the public entry points in an isolated Linux container, run `sh scripts/verify.sh`. The check starts separate clients and uses real Linux files and process exits.

[Protocol and file formats](PROTOCOL.md)
