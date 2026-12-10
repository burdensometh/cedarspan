"""Private-style process checks for column-family retirement and same-name rebuild.

Reuses the public blackbox harness helpers (Server/Peer/crashing_request/poll).
Run: python3 -B scripts/retire_check.py --bin target/release/cedarspan
"""
import argparse
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from blackbox import Server, Peer, crashing_request, poll  # noqa: E402


def check_flow(bin_path, root):
    db = root / "retire-flow"
    archives = root / "archives-flow"
    with Server(bin_path, db, "--checkpoints", archives) as srv:
        with srv.connect() as w, srv.connect() as pin, srv.connect() as sub:
            assert w.req("CREATE samples") == ["CREATE", "1"]
            assert w.req("CREATE offsets") == ["CREATE", "2"]
            assert w.req("SUBSCRIBE oldwatch 0 samples") == ["SUBSCRIBE", "0"]
            assert w.req("BATCH b1 P:samples:6b31:7631 P:offsets:6f31:6f7631") == \
                ["BATCH", "1", "0", "2"]
            assert w.req("BATCH b2 P:samples:6b32:7632 P:offsets:6f32:6f7632") == \
                ["BATCH", "2", "0", "2"]
            assert w.req("FLUSH samples")[2] == "2"
            assert pin.req("PIN") == ["PIN", "2"]

            assert w.req("RETIRE samples") == ["RETIRE", "1"]

            status = w.req("STATUS")
            r_records = [t for t in status if t.startswith("R:samples:")]
            f_samples = [t for t in status if t.startswith("F:samples:")]
            assert len(r_records) == 1, status
            assert r_records[0].split(":")[:4] == ["R", "samples", "1", "2"], r_records
            assert f_samples == [], status
            assert any(t.startswith("F:offsets:2:") for t in status), status

            # The fixed reader finishes the old generation through its old view.
            assert pin.req("GET samples 6b31") == ["GET", "2", "1:7631"]
            assert pin.req("GET samples 6b32") == ["GET", "2", "2:7632"]
            assert pin.req("SCAN samples - * F - 8")[:3] == ["SCAN", "2", "0"]

            # The old subscription drains both complete cross-family batches.
            delivery, through, observed, entries = poll(sub, "oldwatch", 8)
            assert through == 2 and observed == 2 and len(entries) == 2
            assert entries[0] == "1,b1,P:samples:6b31:7631,P:offsets:6f31:6f7631"
            assert entries[1] == "2,b2,P:samples:6b32:7632,P:offsets:6f32:6f7632"
            assert sub.req(f"ACK oldwatch {delivery}") == ["ACK", "2", "0"]

            # Recreate under the original name: fresh identity (id 3, offsets holds 2).
            assert w.req("CREATE samples") == ["CREATE", "3"]
            assert w.req("GET samples 6b31") == ["GET", "2", "*"]
            assert w.req("BATCH b3 P:samples:6b6e6577:6e6577 P:offsets:6f33:6f7633") == \
                ["BATCH", "3", "0", "2"]
            assert w.req("GET samples 6b6e6577") == ["GET", "3", "3:6e6577"]
            assert w.req("GET samples 6b31") == ["GET", "3", "*"]

            # The old pin is isolated from the new generation.
            assert pin.req("GET samples 6b31") == ["GET", "2", "1:7631"]

            # The old subscription (id 1) cannot follow generation id 3.
            d, through, observed, entries = poll(sub, "oldwatch", 8)
            assert d == 0 and entries == [] and through >= 3 and observed == 3

            subs = w.req("SUBS")
            sline = [t for t in subs if t.startswith("S:oldwatch:")]
            assert len(sline) == 1, subs
            fields = sline[0].split(":")
            assert fields[1] == "oldwatch" and fields[2] == "3" and fields[7] == "samples", sline

    # Reopen the same directory: retirement + rebuild + subscription positions persist.
    with Server(bin_path, db) as srv, srv.connect() as conn:
        families = conn.req("FAMILIES")
        assert families[:2] == ["FAMILIES", "3"], families
        assert families[2:] == ["offsets", "samples"], families
        assert conn.req("GET samples 6b31") == ["GET", "3", "*"]
        assert conn.req("GET samples 6b6e6577") == ["GET", "3", "3:6e6577"]
        delivery, through, _, entries = poll(conn, "oldwatch", 8)
        assert delivery == 0 and entries == [] and through == 3
        assert any(t.startswith("S:oldwatch:") for t in conn.req("SUBS"))

    info = subprocess_check(bin_path, db, ["inspect", "--dir", str(db), "--deep"])
    assert "REPLAY commits=3 writes=6" in info, info
    assert "FAMILY samples 1 2 1 " in info and "RETIRED 2" in info, info
    assert "FAMILY samples 3 0 0 0" in info, info

    # A checkpoint taken after the swap carries both generations and is reopenable.
    with Server(bin_path, db, "--checkpoints", archives) as srv, srv.connect() as conn:
        assert conn.req("CHECKPOINT after-retire")[1] == "3"
    checkpoint = archives / "after-retire"
    cp_info = subprocess_check(bin_path, checkpoint, ["inspect", "--dir", str(checkpoint), "--deep"])
    assert "REPLAY commits=3 writes=6" in cp_info, cp_info
    with Server(bin_path, checkpoint) as srv, srv.connect() as conn:
        assert conn.req("GET samples 6b6e6577") == ["GET", "3", "3:6e6577"]
        assert conn.req("GET samples 6b31") == ["GET", "3", "*"]
    print("retire flow: pins, old feed, no-follow, cross-family batches, reopen, inspect, checkpoint: OK", flush=True)


def subprocess_check(bin_path, directory, args):
    import subprocess
    return subprocess.check_output([bin_path, *args], cwd=str(directory), text=True)


def seed_retire_db(bin_path, db):
    with Server(bin_path, db) as srv, srv.connect() as conn:
        assert conn.req("CREATE samples") == ["CREATE", "1"]
        assert conn.req("CREATE offsets") == ["CREATE", "2"]
        assert conn.req("SUBSCRIBE watch 0 samples") == ["SUBSCRIBE", "0"]
        assert conn.req("BATCH seed P:samples:6b6f6c64:6f6c64 P:offsets:6f31:6f7631") == \
            ["BATCH", "1", "0", "2"]
        assert conn.req("FLUSH samples")[2] == "1"


def check_crash_matrix(bin_path, root):
    for stage in ["retire-manifest", "retire", "retire-sync", "retire-family", "manifest-sync"]:
        db = root / f"crash-{stage.replace('-', '_')}"
        seed_retire_db(bin_path, db)
        with Server(bin_path, db, "--crash-at", stage) as srv:
            crashing_request(srv, "RETIRE samples")
        # Reopen: the published retirement must survive and the name is unbound.
        with Server(bin_path, db) as srv, srv.connect() as conn:
            families = conn.req("FAMILIES")
            assert families[2:] == ["offsets"], (stage, families)
            records = [t for t in conn.req("STATUS") if t.startswith("R:samples:")]
            assert len(records) == 1, (stage, records)
            parts = records[0].split(":")
            assert parts[:6] == ["R", "samples", "1", "1", "1", "1"], (stage, records)
            assert int(parts[6]) > 0, (stage, records)
            # The old consumer can still drain the old batch after the crash reopen.
            delivery, through, _, entries = poll(conn, "watch", 4)
            assert delivery > 0 and through == 1 and len(entries) == 1, (stage, delivery, entries)
            assert entries[0].startswith("1,seed,P:samples:6b6f6c64:6f6c64,"), entries
            assert conn.req(f"ACK watch {delivery}")[1] == "1"
            # Rebuild with the original name: fresh id and no old data.
            assert conn.req("CREATE samples") == ["CREATE", "3"], stage
            assert conn.req("GET samples 6b6f6c64") == ["GET", "1", "*"], stage
            assert conn.req("BATCH after P:samples:6e6577:78") == ["BATCH", "2", "0", "1"], stage
            assert conn.req("GET samples 6e6577") == ["GET", "2", "2:78"], stage
        info = subprocess_check(bin_path, db, ["inspect", "--dir", str(db), "--deep"])
        assert "REPLAY commits=2 writes=3" in info, (stage, info)
        print(f"retire crash at {stage}: effective retirement persists, old feed drains, rebuild empty: OK", flush=True)


def wait_paused(peer, point):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if peer.req("CONTROL")[-1] == point:
            return
        time.sleep(0.01)
    raise AssertionError(f"service did not pause at {point}")


def check_pause(bin_path, root):
    db = root / "retire-pause"
    seed_retire_db(bin_path, db)
    with Server(bin_path, db, "--pause-at", "retire-manifest:1") as srv:
        with srv.connect() as writer, srv.connect() as ctl:
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(writer.req, "RETIRE samples")
                try:
                    wait_paused(ctl, "retire-manifest")
                    assert not future.done()
                    status = ctl.req("STATUS")
                    assert any(t.startswith("R:samples:1:") for t in status), status
                    assert not [t for t in status if t.startswith("F:samples:")], status
                    assert ctl.req("PING")[1] == str(srv.pid)
                finally:
                    assert ctl.req("RESUME") == ["RESUME", "1"]
                assert future.result(timeout=8) == ["RETIRE", "1"]
    with Server(bin_path, db) as srv, srv.connect() as conn:
        assert conn.req("FAMILIES")[2:] == ["offsets"]
        assert conn.req("CREATE samples") == ["CREATE", "3"]
    print("retire pause boundary holds completed switch and resumes: OK", flush=True)


def check_drop_alias(bin_path, root):
    db = root / "retire-alias"
    with Server(bin_path, db) as srv, srv.connect() as conn:
        assert conn.req("CREATE temp") == ["CREATE", "1"]
        assert conn.req("DROP temp") == ["RETIRE", "1"]
        records = [t for t in conn.req("STATUS") if t.startswith("R:temp:")]
        assert records == ["R:temp:1:0:0:0:0"], records
        assert conn.req("CREATE temp") == ["CREATE", "2"]
        assert conn.req("GET temp 00") == ["GET", "0", "*"]
    print("DROP alias and immediate recreate: OK", flush=True)


def check_consume_cli(bin_path, root):
    db, spool = root / "retire-consume", root / "spool-consume"
    with Server(bin_path, db) as srv, srv.connect() as conn:
        assert conn.req("CREATE samples") == ["CREATE", "1"]
        assert conn.req("SUBSCRIBE con 0 samples") == ["SUBSCRIBE", "0"]
        assert conn.req("BATCH old P:samples:6b6f6c64:6f6c64") == ["BATCH", "1", "0", "1"]
    args = [bin_path, "consume", "--sub", "con", "--source", "local", "--out", str(spool)]
    with Server(bin_path, db) as srv:
        address = f"{srv.address[0]}:{srv.address[1]}"
        first = subprocess.run([*args, "--address", address], check=True, text=True,
                              stdout=subprocess.PIPE).stdout.strip().splitlines()
        assert any(line.startswith("CONFIRMED 1 1 ") for line in first), first
        assert first[-1] == "IDLE 1", first
        files = list(spool.glob("delivery-*.log"))
        assert len(files) == 1 and b"1,old,P:samples:6b6f6c64:6f6c64" in files[0].read_bytes()

        # Retire + rebuild + a new-generation write while the durable consumer
        # keeps the same source/subscription/spool identity.
        with srv.connect() as conn:
            assert conn.req("RETIRE samples") == ["RETIRE", "1"]
            assert conn.req("CREATE samples") == ["CREATE", "2"]
            assert conn.req("BATCH new P:samples:6e6577:78") == ["BATCH", "2", "0", "1"]
        second = subprocess.run([*args, "--address", address], check=True, text=True,
                                stdout=subprocess.PIPE).stdout.strip()
        assert second == "IDLE 2", second
        assert files == list(spool.glob("delivery-*.log")), "no new spool delivery for the new generation"
    print("durable consume CLI drains old batch and stays bound to the old id: OK", flush=True)


def main():
    cli = argparse.ArgumentParser()
    cli.add_argument("--bin", type=Path, required=True)
    args = cli.parse_args()
    executable = args.bin.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="cedarspan-retire-") as work:
        root = Path(work)
        check_drop_alias(executable, root)
        check_flow(executable, root)
        check_consume_cli(executable, root)
        check_crash_matrix(executable, root)
        check_pause(executable, root)
    print("ALL RETIRE PROCESS CHECKS OK")


if __name__ == "__main__":
    main()
