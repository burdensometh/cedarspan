# Wire protocol

The server accepts newline-terminated ASCII commands and replies with one line per command. An `OK` reply is followed by an operation tag and fields. An `ERR` reply contains a stable error category and a message. The larger of the request and response limits is 2 MiB, including newline. All keys and values are hex encoded. Use `-` for empty bytes, `*` for an unused scan boundary or an absent key in a read response, and `!` for the value portion of a deleted cell.

An `ERR QUARANTINED` reply means the targeted column family has been taken offline because an online check found one of its published files missing or invalid. A quarantined family refuses every read and write; a batch that names it (including a condition-only reference) is rejected before anything is staged, so healthy families in the same batch are never modified. Other families keep serving normally in the same process. Each family record in `STATUS` ends with a `quarantined` flag. Quarantine is durable and sticky: it still applies after reopening, and is only cleared by an operator repairing the files and removing the `QUARANTINE` marker. A `RUNS ... VERIFY` failure both returns `ERR CORRUPT` and quarantines the family immediately.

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

## Maintenance

| Request | Reply after OK |
| --- | --- |
| `FLUSH family` | `FLUSH family_id through table_id rows bytes` |
| `COMPACT family` | `COMPACT family_id through table_id retired_files bytes` |
| `STATUS` | Header with last sequence, manifest generation, write state and recovery counts, followed by family records ending in a quarantine flag |
| `WAL after limit` | `WAL more W:start:end:bytes ...` |
| `RUNS family after limit LIST/VERIFY` | `RUNS family_id generation frontier more verified_bytes T:number:min_seq:max_seq:rows:bytes:first:last ...` |
| `CHECKPOINT directory_name` | `CHECKPOINT sequence files bytes` |
| `AUTO STATUS/PAUSE/RESUME/RUN` | Scheduler state and recent work |
| `AUTO CONFIG period_ms flush_bytes compact_runs work_per_turn` | Scheduler state after updating policy |
| `CONTROL` / `RESUME` | Controlled boundary status / whether a pause was released |
| `PING` / `QUIT` | `PONG process_id` / `BYE` |

A table ID of zero means the command created no physical table. In the WAL list, end sequence zero means the file contains no committed transactions. In `RUNS`, pagination belongs to the reported manifest generation. `VERIFY` captures published file handles at that generation and checks physical contents against the opened state. If a published file is missing or fails that check, the command returns `ERR CORRUPT` and the family is quarantined there and then. The scheduler can be enabled at startup and never schedules work for quarantined families. A zero compaction threshold disables routine compaction while still handling full run lists. A forced sweep uses the current policy thresholds. It does not flush idle families unconditionally.

The startup options `--crash-at stage[:count]` and `--pause-at stage[:count]` provide controlled exits or holds for database operators. The argument counts matching boundary occurrences. Controlled exits terminate the service with 86, without application-level cleanup. Available stages are `wal-partial` (exit only), `wal-prepare`, `wal-sync`, `table-ready`, `manifest-sync` and `feed-sync`. These are process boundaries. A physical power-loss guarantee also depends on the underlying filesystem and device honoring synchronization.

## Files

- `OWNER` is used for a nonblocking exclusive advisory lock.
- `MANIFEST` contains stable family names and identifiers, per-family frontiers and table extents. It uses a `CEDVER01` envelope.
- `tables/f<id>-<number>.sst` uses a `CEDSST01` envelope and strictly ordered keys.
- `wal/<start>.wal` starts with `CEDLOG01`, little-endian start sequence and CRC32. Each frame starts with `CEDF`, a 32-bit size and a CRC32 of the payload. A commit record identifies its prepare by sequence and CRC32 and closes exactly one prepared batch.
- `SUBSCRIPTIONS` uses a `CEDSUB01` envelope with a delivery allocator and the current persisted cursor, acknowledged ID and pending delivery for each subscription.
- `QUARANTINE` uses a `CEDQA001` envelope. It lists quarantined column families as family ID and human-readable reason. Its presence makes the named families refuse all reads and writes; the marker is rewritten whenever a family is quarantined and is intentionally never removed automatically. A missing or corrupt published table found while opening a store also produces an entry here instead of failing the whole open, as long as the manifest and WAL are intact.

The fixed-width integers in the envelope and payloads use little endian. An envelope is eight magic bytes, a u64 payload length, payload bytes and the payload's u32 CRC32. Variable byte fields are prefixed by a u32 length.
