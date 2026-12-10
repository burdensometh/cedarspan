# Wire protocol

The server accepts newline-terminated ASCII commands and replies with one line per command. An `OK` reply is followed by an operation tag and fields. An `ERR` reply contains a stable error category and a message. The larger of the request and response limits is 2 MiB, including newline. All keys and values are hex encoded. Use `-` for empty bytes, `*` for an unused scan boundary or an absent key in a read response, and `!` for the value portion of a deleted cell.

## Commits and reads

| Request | Reply after OK |
| --- | --- |
| `CREATE family` | `CREATE family_id` |
| `BATCH token op ...` | `BATCH sequence duplicate mutation_count` |
| `GET family key` | `GET view_sequence cell` |
| `MULTIGET family:key ...` | `MULTIGET view_sequence cell ...` |
| `SCAN family lower upper F/R after limit` | `SCAN view_sequence more examined key:revision:value ...` |
| `PIN` / `UNPIN` | `PIN sequence` / `UNPIN sequence` |
| `FAMILIES` | `FAMILIES view_sequence family ...` |
| `WAIT sequence milliseconds` | `WAIT observed_sequence` |

A cell is either `*`, `revision:!` or `revision:value`. Range bounds are inclusive lower and exclusive upper. The `after` cursor is always exclusive and follows the scan direction. A scan may return fewer than its requested number of rows if it reaches the byte limit. Use its last key for the next request when `more=1`. Commands without a pinned view read one current snapshot per request. A pinned view is connection-local and covers all families. The connection releases its pin on disconnect. Writes always operate on current state even on a connection that holds a pin.

A batch has at most 256 conditions and 256 mutations, with a combined data payload of at most 512 KiB. Keys can be up to 1 KiB and values up to 16 KiB. The following operations can appear in the batch.

| Operation | Behavior |
| --- | --- |
| `P:family:key:value` | Put bytes, including empty values |
| `D:family:key` | Record a delete |
| `M:family:key` | Require a missing value, including a tombstone |
| `E:family:key:value` | Require an existing value equal to the supplied bytes |
| `R:family:key:revision` | Require the indicated revision, including a tombstone revision |

The token is an optional retry identity. Use `-` to omit it. Conditions run before any batch writes. Every successful nonduplicate batch creates exactly one sequence. Duplicate requests return their original receipt.

## Delivery

| Request | Reply after OK |
| --- | --- |
| `SUBSCRIBE name after selection` | `SUBSCRIBE cursor` |
| `POLL name limit` | `POLL delivery through observed count transaction ...` |
| `ACK name delivery` | `ACK cursor duplicate` |
| `SUBS` | `SUBS S:name:cursor:last_ack:pending_id:pending_through:pending_count:selection ...` |
| `UNSUBSCRIBE name` | `UNSUBSCRIBE` |

Use a numeric sequence for `after`, or `LATEST` to start after the last commit present at registration. The selection is `*` or a comma-separated list of family names. Transactions are complete and use comma-separated fields `sequence,token,operation,...` with only mutations included. The token is `-` when it was omitted. Delivery zero means an empty result. A filtered window can advance `through` beyond the last included commit. If it finds no matching commit within its bounded window, the server advances the cursor automatically. A newer `observed` sequence with zero delivery means the client can immediately poll again. A returned delivery stays pending until the correct identity is acknowledged. An old delivery cannot advance a newly created subscription with the same name.

## Handoff

A new consumer first exports several column families at one shared commit position and then reads the changes after it. A handoff has a client-chosen identity using the same identifier grammar as family names (at most 48 characters). The identity is durable in the store directory: reissuing `BEGIN` with the same identity and the same selection returns the original pinned position and row count with `duplicate=1`; the same identity with a different selection is a `CONFLICT`.

| Request | Reply after OK |
| --- | --- |
| `HANDOFF BEGIN id selection` | `HANDOFF BEGIN id base duplicate rows families` |
| `HANDOFF PAGE id family after limit` | `HANDOFF PAGE id base family more examined key:revision:cell ...` |
| `HANDOFF DONE id` | `HANDOFF DONE id base rows duplicate` |
| `HANDOFF POLL id limit` | `HANDOFF POLL delivery through observed count transaction ...` |
| `HANDOFF ACK id delivery` | `HANDOFF ACK cursor duplicate` |
| `HANDOFF LIST` | `HANDOFF LIST count H:id:base:rows:complete:cursor:pending_id:pending_through:pending_count:families ...` |

The selection uses the same `*` or comma-separated family list grammar as `SUBSCRIBE`. With `*`, the set is the families existing at `BEGIN` and is frozen; families created later are not added to that handoff. `base` is the single commit sequence shared by every exported family, and the snapshot is the exact projection of the selected families at `base`, including tombstones. Snapshot rows are ordered by key and each cell uses the same encoding as a read cell: `revision:!` for a tombstone, `revision:-` for an empty value, otherwise `revision:hex`. The page `after` field is an exclusive hex key cursor (`*` starts at the beginning), `limit` is in `1..=4096`, and pages also obey a byte budget; when `more=1`, continue from the last returned key. Pages are repeatable at the same cursor and the server keeps no per-connection page progress, so a page reply lost to a broken connection is retried unchanged and resumes from the last durable cursor held by the consumer.

`DONE` records that the snapshot export finished and returns the stable receipt `base` and `rows` (the number of snapshot cells including tombstones). Repeating `DONE` after a lost receipt returns the same values with `duplicate=1`. The incremental tail starts at `base`: `POLL` returns complete commits with sequence greater than `base` that touch a selected family, encoded with the same transaction fields as `POLL` deliveries and always carrying the whole batch, including mutations in families outside the selection. As with subscriptions, a filtered window can advance `through` past the last included commit, a pending delivery is replayed by repeated polls (even with a different limit), and `ACK` of the same delivery identity returns the persisted cursor with `duplicate=1`. The handoff record, its tail cursor, last acknowledgement and pending delivery are persisted; after a service restart the same identity serves the identical snapshot (rebuilt from the retained WAL at the recorded `base`) and continues the tail from its persisted position. Merging the snapshot cells with the acknowledged tail transactions in commit order reconstructs the online projection.

## Maintenance

| Request | Reply after OK |
| --- | --- |
| `FLUSH family` | `FLUSH family_id through table_id rows bytes` |
| `COMPACT family` | `COMPACT family_id through table_id retired_files bytes` |
| `STATUS` | Header with last sequence, manifest generation, write state and recovery counts, followed by family records |
| `WAL after limit` | `WAL more W:start:end:bytes ...` |
| `RUNS family after limit LIST/VERIFY` | `RUNS family_id generation frontier more verified_bytes T:number:min_seq:max_seq:rows:bytes:first:last ...` |
| `CHECKPOINT directory_name` | `CHECKPOINT sequence files bytes` |
| `AUTO STATUS/PAUSE/RESUME/RUN` | Scheduler state and recent work |
| `AUTO CONFIG period_ms flush_bytes compact_runs work_per_turn` | Scheduler state after updating policy |
| `CONTROL` / `RESUME` | Controlled boundary status / whether a pause was released |
| `PING` / `QUIT` | `PONG process_id` / `BYE` |

A table ID of zero means the command created no physical table. In the WAL list, end sequence zero means the file contains no committed transactions. In `RUNS`, pagination belongs to the reported manifest generation. `VERIFY` captures published file handles at that generation and checks physical contents against the opened state. The scheduler can be enabled at startup. A zero compaction threshold disables routine compaction while still handling full run lists. A forced sweep uses the current policy thresholds. It does not flush idle families unconditionally.

The startup options `--crash-at stage[:count]` and `--pause-at stage[:count]` provide controlled exits or holds for database operators. The argument counts matching boundary occurrences. Controlled exits terminate the service with 86, without application-level cleanup. Available stages are `wal-partial` (exit only), `wal-prepare`, `wal-sync`, `table-ready`, `manifest-sync`, `feed-sync` and `handoff-sync`. These are process boundaries. A physical power-loss guarantee also depends on the underlying filesystem and device honoring synchronization.

## Files

- `OWNER` is used for a nonblocking exclusive advisory lock.
- `MANIFEST` contains stable family names and identifiers, per-family frontiers and table extents. It uses a `CEDVER01` envelope.
- `tables/f<id>-<number>.sst` uses a `CEDSST01` envelope and strictly ordered keys.
- `wal/<start>.wal` starts with `CEDLOG01`, little-endian start sequence and CRC32. Each frame starts with `CEDF`, a 32-bit size and a CRC32 of the payload. A commit record identifies its prepare by sequence and CRC32 and closes exactly one prepared batch.
- `SUBSCRIPTIONS` uses a `CEDSUB01` envelope with a delivery allocator and the current persisted cursor, acknowledged ID and pending delivery for each subscription.
- `HANDOFFS` uses a `CEDHOF01` envelope with a delivery allocator and, for each handoff identity, its pinned base sequence, selected family identifiers, snapshot cell count, completion flag and persisted tail cursor, acknowledged delivery ID and pending delivery.

The fixed-width integers in the envelope and payloads use little endian. An envelope is eight magic bytes, a u64 payload length, payload bytes and the payload's u32 CRC32. Variable byte fields are prefixed by a u32 length.
