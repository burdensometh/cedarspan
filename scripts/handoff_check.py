#!/usr/bin/env python3
"""S10 handoff process checks.

Certifies the durable, identity-keyed multi-family handoff:

* one BEGIN pins a single commit position across all exported families;
* writers keep committing while snapshot pages are exported;
* a disconnect mid-export, a service restart, and lost DONE/ACK replies all
  resume the same handoff identity from the original snapshot and tail point;
* post-snapshot cross-family batches are delivered whole and in order;
* the merged snapshot + tail projection equals the live database.

Run: python3 -B scripts/handoff_check.py --bin target/release/cedarspan
"""
import argparse
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from blackbox import Peer, Server  # noqa: E402


def hx(data: bytes) -> str:
    return data.hex()


def unhex(text: str) -> bytes:
    return bytes.fromhex(text)


def req(conn: Peer, command: str):
    line = conn.line(command)
    assert line.startswith("OK "), f"expected OK for {command!r}, got {line!r}"
    return line.split()[1:]


def expect_err(conn: Peer, command: str, category: str):
    line = conn.line(command)
    assert line.startswith(f"ERR {category} "), f"{command}: expected ERR {category}, got {line!r}"
    return line


def batch(conn: Peer, token: str, ops):
    fields = req(conn, f"BATCH {token} " + " ".join(ops))
    assert fields[0] == "BATCH", fields
    return int(fields[1]), fields[2] == "1", int(fields[3])


def p(family: str, key: bytes, value: bytes) -> str:
    return f"P:{family}:{hx(key)}:{hx(value)}"


def d(family: str, key: bytes) -> str:
    return f"D:{family}:{hx(key)}"


def parse_snapshot_row(item: str):
    key_hex, rev, cell = item.split(":")
    key = unhex(key_hex)
    seq = int(rev)
    if cell == "!":
        value = None
    elif cell == "-":
        value = b""
    else:
        value = unhex(cell)
    return key, seq, value


def parse_tx(tx: str):
    fields = tx.split(",")
    seq = int(fields[0])
    token = fields[1]
    ops = fields[2:]
    return seq, token, ops


class Model:
    """Local deterministic projection of every batch this script sends."""

    def __init__(self, families):
        self.families = {name: {} for name in families}
        self.seq = 0
        self.sent_ops = {}

    def apply(self, seq: int, ops):
        self.seq = max(self.seq, seq)
        self.sent_ops[seq] = list(ops)
        for op in ops:
            kind, family, rest = op.split(":", 2)
            if kind == "P":
                key_hex, value_hex = rest.split(":", 1)
                self.families[family][unhex(key_hex)] = (seq, unhex(value_hex))
            elif kind == "D":
                self.families[family][unhex(rest)] = (seq, None)
            else:
                raise AssertionError(op)

    def snapshot_at(self, base: int, families):
        """Projection of the selected families exactly at commit `base`."""
        result = {name: {} for name in families}
        for seq in range(1, base + 1):
            for op in self.sent_ops.get(seq, []):
                kind, family, rest = op.split(":", 2)
                if family not in families:
                    continue
                if kind == "P":
                    key_hex, value_hex = rest.split(":", 1)
                    result[family][unhex(key_hex)] = (seq, unhex(value_hex))
                else:
                    result[family][unhex(rest)] = (seq, None)
        return result


def page_snapshot(conn: Peer, hid: str, family: str, after, limit: int, base: int):
    """Page one family from a handoff cursor; returns (rows, last_key, more)."""
    after_token = "*" if after is None else hx(after)
    fields = req(conn, f"HANDOFF PAGE {hid} {family} {after_token} {limit}")
    assert fields[0] == "HANDOFF" and fields[1] == "PAGE", fields
    tag, pid, pbase, pfamily, more, examined, *rows = fields[1:]
    assert pid == hid and pfamily == family
    assert int(pbase) == base, fields
    assert int(examined) >= len(rows)
    parsed = [parse_snapshot_row(row) for row in rows]
    last = parsed[-1][0] if parsed else None
    return parsed, last, more == "1"


def verify_against_live(address, families, merged):
    """Open a fresh pinned view and compare the merged projection to SCAN."""
    with Peer(address) as view:
        pin = req(view, "PIN")
        assert pin[0] == "PIN"
        view_seq = int(pin[1])
        live = {}
        for family in families:
            live[family] = {}
            after = None
            while True:
                after_token = "*" if after is None else hx(after)
                fields = req(view, f"SCAN {family} * * F {after_token} 64")
                assert fields[0] == "SCAN"
                seen = int(fields[1])
                more = fields[2]
                assert seen == view_seq
                for row in fields[4:]:
                    key, rev, value = parse_snapshot_row(row)
                    # SCAN never emits tombstones; parse_snapshot_row treats ! too.
                    assert value is not None, "SCAN returned a tombstone"
                    assert key not in live[family]
                    live[family][key] = (rev, value)
                    after = key
                if more == "0":
                    break
        unpin = req(view, "UNPIN")
        assert unpin == ["UNPIN", str(view_seq)], unpin

    for family in families:
        for key, (seq, value) in live[family].items():
            merged_cell = merged[family].get(key)
            assert merged_cell is not None, f"merged missing live {family}:{key.hex()}"
            mseq, mvalue = merged_cell
            assert mseq == seq and mvalue == value, (family, key.hex(), (mseq, mvalue), (seq, value))
        for key, cell in merged[family].items():
            seq, value = cell
            if value is None:
                assert key not in live[family], f"tombstone {family}:{key.hex()} is live"
            else:
                assert key in live[family], f"merged extra live {family}:{key.hex()}"
                assert live[family][key] == (seq, value)


def check_main_flow(bin_path: Path, root: Path):
    db = root / "handoff-main"
    families = ["a", "b"]
    model = Model(["a", "b", "c"])

    # ---- Phase 1: seed at position 2, begin, interrupt mid-export, writers.
    s1 = Server(bin_path, db)
    try:
        admin = s1.connect()
        assert req(admin, "CREATE a") == ["CREATE", "1"]
        assert req(admin, "CREATE b") == ["CREATE", "2"]
        assert req(admin, "CREATE c") == ["CREATE", "3"]

        pre = [
            ("h-seed-1", [p("a", b"k1", b"aa"), p("b", b"k1", b"bb")]),
            ("h-seed-2", [p("a", b"k2", b"cc"), d("b", b"k1")]),
            ("h-seed-3", [p("a", b"k3", b"ddd"), p("b", b"k2", b"ee")]),
            ("h-seed-4", [p("a", b"k4", b"eeee"), p("b", b"k3", b"fff")]),
            ("h-seed-5", [p("a", b"k5", b"ggggg"), d("a", b"k2"), p("c", b"c0", b"z")]),
        ]
        base = 0
        for token, ops in pre:
            seq, dup, count = batch(admin, token, ops)
            assert not dup and count == len(ops)
            model.apply(seq, ops)
            base = seq
        assert base == 5
        req(admin, "FLUSH a")
        req(admin, "FLUSH b")
        req(admin, "COMPACT a")
        admin.close()

        ho = s1.connect()
        begin = req(ho, "HANDOFF BEGIN h1 a,b")
        assert begin[:2] == ["HANDOFF", "BEGIN"], begin
        _, _, hid, base_text, dup_text, rows_text, fam_csv = begin
        assert hid == "h1" and int(base_text) == base and dup_text == "0"
        assert fam_csv == "a,b"
        base_rows = model.snapshot_at(base, families)
        expected_rows = sum(len(v) for v in base_rows.values())
        assert int(rows_text) == expected_rows, (rows_text, expected_rows)

        # Read exactly two small pages of family a (k1..k4; k5 remains), then
        # drop the connection mid-export. The last key is the resume cursor.
        prefix_a = []
        cursor = None
        for _ in range(2):
            rows, last, more = page_snapshot(ho, "h1", "a", cursor, 2, base)
            prefix_a.extend(rows)
            cursor = last
            if not more:
                break
        resume_after = cursor
        assert resume_after is not None and len(prefix_a) == 4, prefix_a

        # Writers keep working on their own connection while the export is open.
        post_specs = []
        writer_error = []

        def writer():
            try:
                wc = s1.connect()
                for i in range(14):
                    ops = [
                        p("a", f"p{i}".encode(), f"a{i}-payload".encode()),
                        p("b", f"p{i}".encode(), f"b{i}-payload".encode()),
                    ]
                    if i % 4 == 3:
                        ops.append(p("c", f"cp{i}".encode(), b"cross-c"))
                    if i % 5 == 4:
                        ops.append(d("a", b"k1"))
                    token = f"post-{i:02d}"
                    seq, dup, count = batch(wc, token, ops)
                    assert not dup
                    post_specs.append((seq, ops))
                    model.apply(seq, ops)
                    time.sleep(0.004)
                wc.close()
            except BaseException as exc:  # pragma: no cover - reported via join
                writer_error.append(exc)

        thread = threading.Thread(target=writer)
        thread.start()
        # A few more repeatable page requests while writers commit; the final
        # disconnect still happens with family b and DONE outstanding.
        probe, _, _ = page_snapshot(ho, "h1", "a", None, 1, base)
        assert probe == [prefix_a[0]], (probe, prefix_a)
        thread.join(timeout=30)
        assert not thread.is_alive() and not writer_error, writer_error
        ho.close()
    finally:
        s1.stop()

    post_seqs = [seq for seq, _ in post_specs]
    assert post_seqs == list(range(base + 1, base + 1 + len(post_specs))), post_seqs

    # ---- Phase 2: service restarts; the same identity resumes the snapshot.
    s2 = Server(bin_path, db)
    held_delivery = None
    try:
        r = s2.connect()
        begin = req(r, "HANDOFF BEGIN h1 a,b")
        assert begin[3] == str(base) and begin[4] == "1" and begin[6] == "a,b", begin
        assert int(begin[5]) == expected_rows

        # Resume family a from the exact cursor of the last pre-disconnect row
        # (k4); the remaining k5 page closes the family.
        snap = {"a": {}, "b": {}}
        for key, seq, value in prefix_a:
            snap["a"][key] = (seq, value)
        cursor = resume_after
        while True:
            rows, last, more = page_snapshot(r, "h1", "a", cursor, 2, base)
            for key, seq, value in rows:
                assert key not in snap["a"], "resume page overlapped the prefix"
                snap["a"][key] = (seq, value)
            if not more:
                break
            cursor = last
        # Family b was never exported before the disconnect; page it whole.
        cursor = None
        while True:
            rows, last, more = page_snapshot(r, "h1", "b", cursor, 3, base)
            for key, seq, value in rows:
                snap["b"][key] = (seq, value)
            if not more:
                break
            cursor = last

        assert snap == base_rows, "resumed snapshot differs from the pinned position"

        # Receipt: first DONE answers; a lost-reply retry returns the same receipt.
        done1 = req(r, "HANDOFF DONE h1")
        assert done1 == ["HANDOFF", "DONE", "h1", str(base), str(expected_rows), "0"], done1
        done2 = req(r, "HANDOFF DONE h1")
        assert done2 == ["HANDOFF", "DONE", "h1", str(base), str(expected_rows), "1"], done2

        # Take one tail delivery and hold it unacked across another restart.
        poll = req(r, "HANDOFF POLL h1 2")
        assert poll[:2] == ["HANDOFF", "POLL"], poll
        d_id = int(poll[2])
        d_through = int(poll[3])
        d_observed = int(poll[4])
        d_count = int(poll[5])
        d_txs = poll[6:]
        assert d_id > 0 and d_count == len(d_txs) and d_count > 0
        # Repeated poll with a different limit replays the pending offer.
        replay = req(r, "HANDOFF POLL h1 1")
        assert int(replay[2]) == d_id and replay[6:] == d_txs
        held_delivery = (d_id, d_through, d_observed, d_txs)
        r.close()
    finally:
        s2.stop()

    # ---- Phase 3: restart again; pending delivery and cursor survive.
    s3 = Server(bin_path, db)
    all_txs = list(held_delivery[3])
    try:
        r = s3.connect()
        poll = req(r, "HANDOFF POLL h1 2")
        assert int(poll[2]) == held_delivery[0], poll
        assert poll[6:] == held_delivery[3], "pending delivery changed across restart"
        ack = req(r, f"HANDOFF ACK h1 {held_delivery[0]}")
        assert ack == ["HANDOFF", "ACK", str(held_delivery[1]), "0"], ack
        ack_dup = req(r, f"HANDOFF ACK h1 {held_delivery[0]}")
        assert ack_dup == ["HANDOFF", "ACK", str(held_delivery[1]), "1"], ack_dup

        # Drain the remainder, with pending-replay/ack discipline.
        delivered_ids = {held_delivery[0]}
        while True:
            poll = req(r, "HANDOFF POLL h1 2")
            assert poll[:2] == ["HANDOFF", "POLL"]
            d_id = int(poll[2])
            through = int(poll[3])
            observed = int(poll[4])
            count = int(poll[5])
            txs = poll[6:]
            assert count == len(txs)
            if d_id == 0:
                assert txs == []
                if through < observed:
                    continue
                break
            assert d_id not in delivered_ids, "delivery identity reused"
            delivered_ids.add(d_id)
            all_txs.extend(txs)
            ack = req(r, f"HANDOFF ACK h1 {d_id}")
            assert ack == ["HANDOFF", "ACK", str(through), "0"], ack
            ack_again = req(r, f"HANDOFF ACK h1 {d_id}")
            assert ack_again == ["HANDOFF", "ACK", str(through), "1"], ack_again

        # Identity rules on the live resumed handoff.
        expect_err(r, "HANDOFF BEGIN h1 a,c", "CONFLICT")
        expect_err(r, "HANDOFF PAGE h1 c * 10", "MISSING")
        expect_err(r, "HANDOFF ACK h1 999999", "CONFLICT")
        expect_err(r, "HANDOFF BEGIN h1 bad selection!", "INVALID")
        r.close()

        # Structural tail assertions: exact complete batches, order, coverage.
        delivered_seqs = []
        for tx in all_txs:
            seq, token, ops = parse_tx(tx)
            delivered_seqs.append(seq)
            assert ops == model.sent_ops[seq], (seq, ops, model.sent_ops[seq])
        assert delivered_seqs == sorted(set(delivered_seqs)), delivered_seqs
        expected_tail = [seq for seq in post_seqs
                         if any(op.split(":", 2)[1] in families for op in model.sent_ops[seq])]
        assert delivered_seqs == expected_tail, (delivered_seqs, expected_tail)
        assert all(seq > base for seq in delivered_seqs)

        # Merge snapshot + whole-batch tail and compare to the live database.
        merged = {f: {k: cell for k, cell in snap[f].items()} for f in families}
        for tx in all_txs:
            seq, _token, ops = parse_tx(tx)
            for op in ops:
                kind, family, rest = op.split(":", 2)
                if family not in families:
                    continue
                if kind == "P":
                    key_hex, value_hex = rest.split(":", 1)
                    merged[family][unhex(key_hex)] = (seq, unhex(value_hex))
                else:
                    merged[family][unhex(rest)] = (seq, None)
        verify_against_live(s3.address, families, merged)
    finally:
        s3.stop()

    print("handoff resume, concurrent export, whole cross-family tail and merge: OK", flush=True)


def check_cli_certificate(bin_path: Path, root: Path):
    db = root / "handoff-cli"
    spool = root / "handoff-spool"
    with Server(bin_path, db) as srv:
        with srv.connect() as conn:
            assert req(conn, "CREATE a") == ["CREATE", "1"]
            assert req(conn, "CREATE b") == ["CREATE", "2"]
            for i in range(6):
                seq, dup, _ = batch(conn, f"cli-seed-{i}", [
                    p("a", f"k{i}".encode(), f"av{i}".encode()),
                    p("b", f"k{i}".encode(), f"bv{i}".encode()),
                ])
                assert not dup and seq == i + 1
        args = [
            str(bin_path), "handoff",
            "--address", f"{srv.address[0]}:{srv.address[1]}",
            "--id", "hcli", "--out", str(spool),
            "--families", "a,b", "--page", "3", "--tail", "2", "--verify",
        ]
        first = subprocess_run(args)
        assert first.returncode == 0, first.stdout + first.stderr
        assert "HANDOFF_OK" in first.stdout and "verified=1" in first.stdout, first.stdout
        assert "HANDOFF_BEGIN id=hcli base=6 duplicate=0" in first.stdout

        # A new commit, then re-run the same identity and durable spool dir:
        # the CLI re-exports the original snapshot and catches the new increment.
        with srv.connect() as conn:
            seq, _, _ = batch(conn, "cli-late", [p("a", b"late", b"x"), p("b", b"late", b"y")])
            assert seq == 7
        second = subprocess_run(args)
        assert second.returncode == 0, second.stdout + second.stderr
        assert "HANDOFF_BEGIN id=hcli base=6 duplicate=1" in second.stdout, second.stdout
        assert "HANDOFF_OK" in second.stdout and "cursor=7" in second.stdout, second.stdout
        assert (spool / "handoff.meta").exists()
        assert list(spool.glob("delivery-*.log"))
    print("built-in handoff client with durable spool and verified merge: OK", flush=True)


def subprocess_run(args):
    import subprocess
    return subprocess.run(args, capture_output=True, text=True, timeout=90)


def check_crash_boundary(bin_path: Path, root: Path):
    db = root / "handoff-crash"
    crash = Server(bin_path, db, "--crash-at", "handoff-sync:1")
    try:
        with crash.connect() as conn:
            assert req(conn, "CREATE a") == ["CREATE", "1"]
            assert req(conn, "CREATE b") == ["CREATE", "2"]
            seq, _, _ = batch(conn, "crash-seed", [p("a", b"k", b"v")])
            assert seq == 1
            try:
                conn.line("HANDOFF BEGIN hx a,b")
            except (EOFError, ConnectionResetError, BrokenPipeError, OSError):
                pass
            else:
                raise AssertionError("HANDOFF BEGIN survived the controlled crash")
        crash.check_exit()
    finally:
        crash.stop()
    assert (db / "HANDOFFS").is_file()

    with Server(bin_path, db) as srv:
        with srv.connect() as conn:
            begin = req(conn, "HANDOFF BEGIN hx a,b")
            assert begin[4] == "1" and begin[3] == "1", begin  # duplicate, original base
            rows, last, more = page_snapshot(conn, "hx", "a", None, 16, 1)
            assert rows == [(b"k", 1, b"v")], rows
            done = req(conn, "HANDOFF DONE hx")
            assert done[5] == "0", done
    inspect = subprocess_run([str(bin_path), "inspect", "--dir", str(db), "--deep"])
    assert inspect.returncode == 0, inspect.stderr
    assert "REPLAY commits=1 writes=1" in inspect.stdout, inspect.stdout
    print("handoff persistence boundary crash and identity recovery: OK", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", type=Path, required=True)
    args = parser.parse_args()
    executable = args.bin.resolve(strict=True)
    import tempfile
    with tempfile.TemporaryDirectory(prefix="cedarspan-handoff-") as work:
        root = Path(work)
        check_main_flow(executable, root)
        check_cli_certificate(executable, root)
        check_crash_boundary(executable, root)
    print("public handoff process checks: OK", flush=True)


if __name__ == "__main__":
    main()
