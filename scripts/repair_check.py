#!/usr/bin/env python3
"""End-to-end checks for the offline `cedarspan repair` command.

Covers the operator contract for a column family with a missing published
table:

* rebuilds only the affected family from the retained WAL (values and
  tombstones), keeps the family frontier so unflushed writes replay on open,
  and preserves other families' files and the SUBSCRIPTIONS pending page;
* the rebuilt store reopens, serves the final projection, redelivers the
  original pending delivery identity and accepts ACK;
* a rebuild interrupted at either commit boundary (controlled exit 86) is
  safely retried, including the post-commit crash whose retry is a no-op;
* incomplete/unprovable WAL history or a live owner makes repair refuse with
  a non-zero status and leaves the directory byte-for-byte unchanged;
* repeated repair and the `rebuild` alias are idempotent.

Only the Python standard library is used. The binary is the release build
produced by `cargo build --release`.
"""
import argparse
import hashlib
import select
import socket
import subprocess
import tempfile
from pathlib import Path


def hx(data: bytes) -> str:
    return data.hex()


class Peer:
    def __init__(self, address):
        self.conn = socket.create_connection(address, timeout=10)
        self.reader = self.conn.makefile("rb")

    def line(self, command):
        self.conn.sendall(command.encode("ascii") + b"\n")
        response = self.reader.readline()
        if not response:
            raise EOFError(command)
        return response.decode("ascii").strip()

    def req(self, command):
        line = self.line(command)
        assert line.startswith("OK "), (command, line)
        return line.split()[1:]

    def close(self):
        self.reader.close()
        self.conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class Server:
    def __init__(self, binary, db, *arguments):
        self.process = subprocess.Popen(
            [str(binary), "serve", "--dir", str(db), "--listen", "127.0.0.1:0", *arguments],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            if not select.select([self.process.stdout], [], [], 10)[0]:
                detail = self.process.stderr.read().decode(errors="replace")
                raise TimeoutError(f"server did not become ready: {detail}")
            line = self.process.stdout.readline().decode("ascii").split()
            assert len(line) == 3 and line[0] == "READY", line
            host, port = line[1].rsplit(":", 1)
            self.address = (host, int(port))
        except BaseException:
            self.stop()
            raise

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=8)
        self.process.stdout.close()
        self.process.stderr.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()


def run_cli(binary, *arguments, expect=0):
    result = subprocess.run(
        [str(binary), *arguments], capture_output=True, text=True, timeout=60,
    )
    if expect is not None:
        assert result.returncode == expect, (
            arguments, "rc=", result.returncode, "stdout=", result.stdout, "stderr=", result.stderr,
        )
    return result


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def snapshot(root: Path):
    return {
        str(path.relative_to(root)): sha256_file(path)
        for path in root.rglob("*") if path.is_file()
    }


def seed_scene(binary: Path, root: Path, *, segment_args=(), corrupt=True, bulk=False):
    """Seed the canonical two-family scene.

    orders (id 1): two flush runs (table numbers 1 and 3), then an
    unflushed seq-3 tail containing a put and a delete.
    catalog (id 2): two flush runs (numbers 2 and 4) that must be preserved.
    subscription `ops` has one pending delivery (id 1, sequences 1..3).
    When corrupt is true the smallest orders table (number 1) is removed,
    reproducing "a published table is missing".
    When bulk is true, twelve large catalog batches follow; together with a
    tiny segment budget these force several WAL segments for gap tests.
    """
    root.mkdir(parents=True, exist_ok=True)
    with Server(binary, root, *segment_args) as server, Peer(server.address) as conn:
        assert conn.req("CREATE orders") == ["CREATE", "1"]
        assert conn.req("CREATE catalog") == ["CREATE", "2"]
        assert conn.req("SUBSCRIBE ops 0 orders,catalog") == ["SUBSCRIBE", "0"]
        assert conn.req(
            f"BATCH t1 P:orders:{hx(b'o1')}:{hx(b'order-1')} "
            f"P:catalog:{hx(b'c1')}:{hx(b'cat-1')}"
        ) == ["BATCH", "1", "0", "2"]
        assert conn.req("FLUSH orders")[2] == "1"
        assert conn.req("FLUSH catalog")[2] == "1"
        assert conn.req(
            f"BATCH t2 D:orders:{hx(b'o1')} "
            f"P:orders:{hx(b'o2')}:{hx(b'order-2')} "
            f"P:catalog:{hx(b'c2')}:{hx(b'cat-2')}"
        ) == ["BATCH", "2", "0", "3"]
        assert conn.req("FLUSH orders")[2] == "2"
        assert conn.req("FLUSH catalog")[2] == "2"
        assert conn.req(
            f"BATCH t3 P:orders:{hx(b'o3')}:{hx(b'order-3')} "
            f"D:orders:{hx(b'o2')} P:catalog:{hx(b'c3')}:{hx(b'cat-3')}"
        ) == ["BATCH", "3", "0", "3"]
        poll = conn.req("POLL ops 4")
        assert poll[:5] == ["POLL", "1", "3", "3", "3"], poll
        if bulk:
            # Large enough frames to rotate the 512-byte WAL budget per commit.
            for i in range(12):
                key = f"bk{i}".encode()
                value = b"x" * 300
                reply = conn.req(
                    f"BATCH bulk{i} P:catalog:{hx(key)}:{hx(value)}"
                )
                assert reply == ["BATCH", str(4 + i), "0", "1"], reply
    if corrupt:
        tables = sorted((root / "tables").glob("f00000001-*.sst"))
        assert len(tables) == 2, tables
        tables[0].unlink()
    return root


CANONICAL_ENTRIES = [
    "1,t1,P:orders:6f31:6f726465722d31,P:catalog:6331:6361742d31",
    "2,t2,D:orders:6f31,P:orders:6f32:6f726465722d32,P:catalog:6332:6361742d32",
    f"3,t3,P:orders:6f33:{hx(b'order-3')},D:orders:6f32,P:catalog:6333:{hx(b'cat-3')}",
]


def wire_checks(binary: Path, root: Path, *, write_after=True):
    """Reopen a repaired scene and exercise reads, feed and new writes."""
    with Server(binary, root) as server, Peer(server.address) as conn:
        orders = conn.req(f"MULTIGET orders:{hx(b'o1')} orders:{hx(b'o2')} orders:{hx(b'o3')}")
        assert orders == ["MULTIGET", "3", "2:!", "3:!", f"3:{hx(b'order-3')}"], orders
        catalog = conn.req(f"MULTIGET catalog:{hx(b'c1')} catalog:{hx(b'c2')} catalog:{hx(b'c3')}")
        assert catalog == [
            "MULTIGET", "3",
            f"1:{hx(b'cat-1')}", f"2:{hx(b'cat-2')}", f"3:{hx(b'cat-3')}",
        ], catalog
        poll = conn.req("POLL ops 4")
        assert poll[:5] == ["POLL", "1", "3", "3", "3"], poll
        assert poll[5:] == CANONICAL_ENTRIES, poll[5:]
        assert conn.req("ACK ops 1") == ["ACK", "3", "0"]
        assert conn.req("POLL ops 4") == ["POLL", "0", "3", "3", "0"]
        if write_after:
            assert conn.req(f"BATCH after P:orders:{hx(b'o4')}:{hx(b'order-4')}") == [
                "BATCH", "4", "0", "1",
            ]
            flush = conn.req("FLUSH orders")
            assert flush[:3] == ["FLUSH", "1", "4"], flush
            assert int(flush[3]) > 0 and int(flush[4]) == 3, flush
            assert conn.req(f"GET orders {hx(b'o4')}") == ["GET", "4", f"4:{hx(b'order-4')}"]

    if write_after:
        # The pre-repair surviving orders run was superseded and is reaped on
        # the first engine open; the post-repair flush is durable after restart.
        assert not (root / "tables" / "f00000001-0000000000000003.sst").exists()
        with Server(binary, root) as server, Peer(server.address) as conn:
            poll = conn.req("POLL ops 4")
            assert poll[:5] == ["POLL", "2", "4", "4", "1"], poll
            assert poll[5] == f"4,after,P:orders:{hx(b'o4')}:{hx(b'order-4')}", poll
            assert conn.req("ACK ops 2") == ["ACK", "4", "0"]
            assert conn.req("POLL ops 4") == ["POLL", "0", "4", "4", "0"]
            reads = conn.req(
                f"MULTIGET orders:{hx(b'o3')} orders:{hx(b'o4')} catalog:{hx(b'c3')}"
            )
            assert reads == [
                "MULTIGET", "4",
                f"3:{hx(b'order-3')}", f"4:{hx(b'order-4')}", f"3:{hx(b'cat-3')}",
            ], reads


def check_happy(binary: Path, work: Path):
    root = work / "happy"
    seed_scene(binary, root)
    preserved = {
        "OWNER": sha256_file(root / "OWNER"),
        "SUBSCRIPTIONS": sha256_file(root / "SUBSCRIPTIONS"),
        "wal/00000000000000000001.wal": sha256_file(root / "wal/00000000000000000001.wal"),
        "tables/f00000002-0000000000000002.sst":
            sha256_file(root / "tables/f00000002-0000000000000002.sst"),
        "tables/f00000002-0000000000000004.sst":
            sha256_file(root / "tables/f00000002-0000000000000004.sst"),
        "tables/f00000001-0000000000000003.sst":
            sha256_file(root / "tables/f00000001-0000000000000003.sst"),
    }
    result = run_cli(binary, "repair", "--dir", str(root), "--family", "orders")
    assert "REPAIR family=orders id=1 status=rebuilt frontier=2 latest=3" in result.stdout, result.stdout
    assert "REPAIR_VERIFY generation=7 latest=3 families=2 subscriptions=1" in result.stdout, result.stdout
    assert "replay=ok" in result.stdout
    for relative, digest in preserved.items():
        assert sha256_file(root / relative) == digest, f"preserved file changed: {relative}"
    deep = run_cli(binary, "inspect", "--dir", str(root), "--deep")
    assert "REPLAY commits=3 writes=8" in deep.stdout, deep.stdout
    wire_checks(binary, root)
    print("check happy rebuild + preservation + reopen feed/tail/write: OK", flush=True)


def check_dry_run_and_alias(binary: Path, work: Path):
    root = work / "dry"
    seed_scene(binary, root)
    manifest_before = sha256_file(root / "MANIFEST")
    plan = run_cli(binary, "repair", "--dir", str(root), "--family", "orders", "--dry-run")
    assert "REPAIR_FAMILY name=orders id=1 frontier=2 tables=2 missing=[1(" in plan.stdout, plan.stdout
    assert "REPAIR_PREVIEW family=orders" in plan.stdout and "projection_rows=2" in plan.stdout
    assert sha256_file(root / "MANIFEST") == manifest_before
    # Unknown family is a clean refusal.
    missing = run_cli(binary, "repair", "--dir", str(root), "--family", "ghost", expect=1)
    assert "no column family ghost" in missing.stderr, missing.stderr
    # Alias + auto-detect on the repaired happy scene are idempotent.
    happy = work / "happy"
    again = run_cli(binary, "rebuild-family", "--dir", str(happy), "--family", "orders")
    assert "status=healthy" in again.stdout, again.stdout
    auto = run_cli(binary, "repair", "--dir", str(happy))
    assert "REPAIR status=healthy" in auto.stdout, auto.stdout
    print("check dry-run, unknown family, aliases and idempotency: OK", flush=True)


def check_crash_retry(binary: Path, work: Path, stage: str, label: str):
    root = work / f"crash-{label}"
    seed_scene(binary, root)
    manifest_before_crash = (root / "MANIFEST").read_bytes()
    crashed = run_cli(
        binary, "repair", "--dir", str(root), "--family", "orders",
        f"--crash-at={stage}", expect=86,
    )
    assert f"controlled process exit at {stage}" in crashed.stderr, crashed.stderr
    if stage == "table-ready":
        # Commit point not reached: manifest is untouched and the store still
        # fails open with the original missing-table error.
        assert (root / "MANIFEST").read_bytes() == manifest_before_crash
        still_broken = run_cli(binary, "inspect", "--dir", str(root), expect=1)
        assert "published table missing" in still_broken.stderr, still_broken.stderr
        assert (root / "tables" / "f00000001-0000000000000005.sst").exists()
    else:
        # Commit point reached: the new manifest is valid and deep audit passes.
        deep = run_cli(binary, "inspect", "--dir", str(root), "--deep")
        assert "FAMILY orders 1 2 1 77" in deep.stdout, deep.stdout
    retry = run_cli(binary, "repair", "--dir", str(root), "--family", "orders")
    assert retry.returncode == 0, retry.stderr
    wire_checks(binary, root)
    print(f"check interrupted repair at {stage} retried: OK", flush=True)


def check_refusal_unchanged(binary: Path, work: Path):
    # 1) Entire WAL history removed.
    root = work / "no-wal"
    seed_scene(binary, root)
    for segment in (root / "wal").glob("*.wal"):
        segment.unlink()
    before = snapshot(root)
    refused = run_cli(binary, "repair", "--dir", str(root), "--family", "orders", expect=1)
    assert "repair refuses" in refused.stderr and "WAL" in refused.stderr, refused.stderr
    assert snapshot(root) == before, "refusal mutated the directory"
    assert not (root / ".cedar-repair").exists()
    # The directory is still unopenable (now the WAL-boundary gate fires first
    # because the history was removed); either way the corruption is explicit.
    still_broken = run_cli(binary, "inspect", "--dir", str(root), expect=1)
    assert "CORRUPT" in still_broken.stderr, still_broken.stderr

    # 2) A segment gap in a multi-segment WAL (small segment budget).
    gap = work / "wal-gap"
    seed_scene(binary, gap, segment_args=("--segment-bytes", "512"), bulk=True)
    segments = sorted((gap / "wal").glob("*.wal"))
    assert len(segments) >= 2, [p.name for p in segments]
    # Remove the first segment: the remaining segment starts no longer match
    # the expected contiguous sequence frontier.
    segments[0].unlink()
    before_gap = snapshot(gap)
    refused_gap = run_cli(binary, "repair", "--dir", str(gap), "--family", "orders", expect=1)
    assert "repair refuses" in refused_gap.stderr, refused_gap.stderr
    assert snapshot(gap) == before_gap, "gap refusal mutated the directory"

    # 3) A complete WAL frame with a corrupted checksum.
    crc = work / "bad-crc"
    seed_scene(binary, crc)
    wal = next((crc / "wal").glob("*.wal"))
    data = bytearray(wal.read_bytes())
    assert len(data) > 64
    data[60] ^= 0xFF
    wal.write_bytes(bytes(data))
    before_crc = snapshot(crc)
    refused_crc = run_cli(binary, "repair", "--dir", str(crc), "--family", "orders", expect=1)
    assert "repair refuses" in refused_crc.stderr, refused_crc.stderr
    assert "checksum" in refused_crc.stderr.lower(), refused_crc.stderr
    assert snapshot(crc) == before_crc, "checksum refusal mutated the directory"
    print("check insufficient/corrupt history refusal preserves directory: OK", flush=True)


def check_owner_busy(binary: Path, work: Path):
    root = work / "busy"
    seed_scene(binary, root, corrupt=False)
    with Server(binary, root) as server:
        result = run_cli(binary, "repair", "--dir", str(root), "--family", "orders", expect=1)
        assert "BUSY" in result.stderr and "owner" in result.stderr.lower(), result.stderr
    print("check live owner blocks repair: OK", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", type=Path, required=True)
    parser.add_argument("--work", type=Path)
    args = parser.parse_args()
    binary = args.bin.resolve(strict=True)
    work = args.work or Path(tempfile.mkdtemp(prefix="cedarspan-repair-check-"))
    work.mkdir(parents=True, exist_ok=True)
    print(f"repair check work dir: {work}", flush=True)
    check_happy(binary, work)
    check_dry_run_and_alias(binary, work)
    check_crash_retry(binary, work, "table-ready", "table")
    check_crash_retry(binary, work, "manifest-sync", "manifest")
    check_refusal_unchanged(binary, work)
    check_owner_busy(binary, work)
    print("REPAIR CHECKS OK", flush=True)


if __name__ == "__main__":
    main()
