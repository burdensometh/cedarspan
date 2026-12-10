"""Public process checks. Run inside the Linux verification container."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import select
import socket
import subprocess
import tempfile
import time


class Peer:
    def __init__(self, address):
        self.conn = socket.create_connection(address, timeout=8)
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
    def __init__(self, executable, db, *arguments):
        self.process = subprocess.Popen(
            [executable, "serve", "--dir", db, "--listen", "127.0.0.1:0", *arguments],
            stdout=subprocess.PIPE,
        )
        try:
            if not select.select([self.process.stdout], [], [], 10)[0]:
                raise TimeoutError("Cedarspan startup")
            line = self.process.stdout.readline().decode("ascii").split()
            assert len(line) == 3 and line[0] == "READY", (line, self.process.poll())
            host, port = line[1].rsplit(":", 1)
            self.address = (host, int(port))
            self.pid = int(line[2])
        except BaseException:
            self.stop()
            raise

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        self.process.stdout.close()

    def check_exit(self):
        assert self.process.wait(timeout=8) == 86

    def connect(self):
        return Peer(self.address)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()


def crashing_request(server, command):
    with server.connect() as conn:
        try:
            conn.line(command)
        except (EOFError, ConnectionResetError):
            pass
        else:
            raise AssertionError(f"command unexpectedly replied: {command}")
    server.check_exit()


def named_status(conn):
    tokens = conn.req("STATUS")
    return {key: int(value) for key, value in (
        item.split("=", 1) for item in tokens[1:] if "=" in item
    )}


def family_status(conn, name):
    prefix = f"F:{name}:"
    record, = [entry for entry in conn.req("STATUS") if entry.startswith(prefix)]
    return [int(value) for value in record[len(prefix):].split(":")]


def poll(conn, sub, limit):
    fields = conn.req(f"POLL {sub} {limit}")
    tag, delivery, through, observed, count, *commits = fields
    assert tag == "POLL" and int(count) == len(commits)
    return int(delivery), int(through), int(observed), commits


def history_page(conn, after, through, selection, limit):
    fields = conn.req(f"HISTORY {after} {through} {selection} {limit}")
    tag, scanned, pinned, observed, more, count, *commits = fields
    assert tag == "HISTORY" and int(count) == len(commits)
    return int(scanned), int(pinned), int(observed), more, commits


SEED = "BATCH s1 P:a:78:41 P:b:78:42"
NEXT = "BATCH s2 P:a:78:43 P:b:78:44"


def seed(conn):
    assert conn.req("CREATE a") == ["CREATE", "1"]
    assert conn.req("CREATE b") == ["CREATE", "2"]
    assert conn.req("SUBSCRIBE watch 0 a") == ["SUBSCRIBE", "0"]
    assert conn.req(SEED) == ["BATCH", "1", "0", "2"]
    assert conn.req("FLUSH a")[2] == "1"


def verify_base(bin_path, root):
    db = root / "normal"
    archives = root / "exports"
    with Server(bin_path, db, "--checkpoints", archives) as srv:
        with srv.connect() as writer, srv.connect() as reader:
            seed(writer)
            assert reader.req("PIN") == ["PIN", "1"]
            assert writer.req(NEXT) == ["BATCH", "2", "0", "2"]
            assert writer.line("BATCH fail M:a:78 P:b:79:ff").startswith("ERR CONFLICT ")
            assert reader.req("MULTIGET a:78 b:78") == ["MULTIGET", "1", "1:41", "1:42"]
            assert writer.req("MULTIGET a:78 b:78 b:79") == ["MULTIGET", "2", "2:43", "2:44", "*"]
            assert writer.req("FLUSH a")[2] == "2"
            assert writer.req("COMPACT a")[4] == "2"
            run = writer.req("RUNS a 0 8 VERIFY")
            assert run[:2] == ["RUNS", "1"] and int(run[5]) > 0 and len(run) == 7
            delivery, through, _, entries = poll(writer, "watch", 1)
            assert through == 1 and entries == ["1,s1,P:a:78:41,P:b:78:42"]
            assert writer.req(f"ACK watch {delivery}") == ["ACK", "1", "0"]
            assert writer.req("CHECKPOINT base")[1] == "2"
            assert writer.req("BATCH extra D:a:78 P:b:7a:46")[1] == "3"
            assert reader.req("GET a 78") == ["GET", "1", "1:41"]
            assert writer.req("GET a 78") == ["GET", "3", "3:!"]
    checkpoint = archives / "base"
    info = subprocess.check_output([bin_path, "inspect", "--dir", checkpoint, "--deep"], text=True)
    assert "REPLAY commits=2 writes=4" in info
    comparison = subprocess.check_output(
        [bin_path, "compare", "--left", checkpoint, "--right", db, "--require-prefix"], text=True,
    )
    assert "common=2" in comparison and "prefix=1" in comparison
    with Server(bin_path, checkpoint) as srv, srv.connect() as conn:
        status = named_status(conn)
        assert status["latest"] == 2 and status["covered"] == status["replayed"] == 2
        assert conn.req("MULTIGET a:78 b:78 b:7a") == ["MULTIGET", "2", "2:43", "2:44", "*"]
        delivery, through, _, entries = poll(conn, "watch", 1)
        assert delivery > 0 and through == 2 and entries == ["2,s2,P:a:78:43,P:b:78:44"]
    print("public checkpoint, physical runs, snapshots and retained feed: OK", flush=True)


def verify_wal(bin_path, root):
    for stage, committed in [("wal-partial", False), ("wal-prepare", False), ("wal-sync", True)]:
        db = root / stage
        with Server(bin_path, db, "--segment-bytes", "512") as srv, srv.connect() as conn:
            seed(conn)
        original = sum(path.stat().st_size for path in db.joinpath("wal").glob("*.wal"))
        with Server(bin_path, db, "--crash-at", stage) as srv:
            crashing_request(srv, NEXT)
        assert sum(path.stat().st_size for path in db.joinpath("wal").glob("*.wal")) > original
        with Server(bin_path, db) as srv, srv.connect() as conn:
            status = named_status(conn)
            expected = ["MULTIGET", "2", "2:43", "2:44"] if committed else ["MULTIGET", "1", "1:41", "1:42"]
            assert conn.req("MULTIGET a:78 b:78") == expected
            assert bool(status["trimmed"]) != committed
            assert status["covered"] == 1 and status["replayed"] == (3 if committed else 1)
            assert conn.req(NEXT) == ["BATCH", "2", str(int(committed)), "2"]
    print("public process exits, both recovery sides, retry identity: OK", flush=True)


def verify_tables(bin_path, root):
    for point, published in [("table-ready", False), ("manifest-sync", True)]:
        db = root / point
        with Server(bin_path, db) as srv, srv.connect() as conn:
            seed(conn)
        with Server(bin_path, db, "--crash-at", point) as srv:
            crashing_request(srv, "FLUSH b")
        assert len(list(db.joinpath("tables").glob("*.sst"))) == 2
        with Server(bin_path, db) as srv, srv.connect() as conn:
            status = named_status(conn)
            assert status["replayed"] == int(not published)
            assert status["orphans"] == int(not published)
            assert conn.req("MULTIGET a:78 b:78") == ["MULTIGET", "1", "1:41", "1:42"]
            assert family_status(conn, "b")[1] == int(published)
    print("public interrupted table publication and orphan recovery: OK", flush=True)


def wait_paused(peer, point):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if peer.req("CONTROL")[-1] == point:
            return
        time.sleep(0.01)
    raise AssertionError(f"service did not pause at {point}")


def verify_overlap(bin_path, root):
    db = root / "overlap"
    with Server(bin_path, db, "--pause-at", "table-ready:2") as srv:
        with srv.connect() as writer, srv.connect() as old, srv.connect() as flusher:
            seed(writer)
            assert old.req("PIN") == ["PIN", "1"]
            assert writer.req(NEXT)[1] == "2"
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(flusher.req, "FLUSH a")
                try:
                    wait_paused(writer, "table-ready")
                    assert not future.done()
                    assert writer.req("PING")[1] == str(srv.pid)
                    assert family_status(writer, "a")[1] == 1
                    assert writer.req("BATCH s3 D:a:78 P:b:78:45")[1] == "3"
                    assert old.req("MULTIGET a:78 b:78") == ["MULTIGET", "1", "1:41", "1:42"]
                    assert writer.req("MULTIGET a:78 b:78") == ["MULTIGET", "3", "3:!", "3:45"]
                finally:
                    writer.req("RESUME")
                assert future.result(timeout=8)[2] == "2"
    with Server(bin_path, db) as srv, srv.connect() as conn:
        assert family_status(conn, "a")[1] == 2
        assert family_status(conn, "b")[1] == 0
        assert conn.req("MULTIGET a:78 b:78") == ["MULTIGET", "3", "3:!", "3:45"]
    print("public held flush with overlapping independent reader and writer: OK", flush=True)


def verify_consumer(bin_path, root):
    db, spool = root / "ack", root / "spool"
    with Server(bin_path, db) as srv, srv.connect() as conn:
        seed(conn)
    args = [bin_path, "consume", "--sub", "watch", "--source", "local", "--out", spool]
    with Server(bin_path, db, "--crash-at", "feed-sync:2") as srv:
        failure = subprocess.run([*args, "--address", f"{srv.address[0]}:{srv.address[1]}"], check=False)
        assert failure.returncode != 0
        srv.check_exit()
    files = list(spool.glob("delivery-*.log"))
    assert len(files) == 1 and b"1,s1,P:a:78:41,P:b:78:42" in files[0].read_bytes()
    with Server(bin_path, db) as srv, srv.connect() as conn:
        assert poll(conn, "watch", 1)[0] == 0
        result = subprocess.check_output([*args, "--address", f"{srv.address[0]}:{srv.address[1]}"], text=True)
        assert result.strip() == "IDLE 1"
    assert files == list(spool.glob("delivery-*.log"))
    print("public consumer durable spool and lost confirmation reply: OK", flush=True)


def verify_worker(bin_path, root):
    db = root / "worker"
    with Server(bin_path, db, "--maintain", "--maintenance-ms", "60000", "--flush-above", "1") as srv:
        with srv.connect() as conn:
            conn.req("AUTO PAUSE")
            seed(conn)
            conn.req(NEXT)
            conn.req("AUTO RUN")
            assert family_status(conn, "b")[1] == 0
            conn.req("AUTO RESUME")
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                if family_status(conn, "b")[1] == 2:
                    break
                time.sleep(0.01)
            else:
                raise AssertionError("background maintenance did not flush b")
            assert conn.req("PING")[1] == str(srv.pid)
    print("public opt-in maintenance with online control: OK", flush=True)


def verify_visibility(bin_path, root):
    db = root / "commit-visibility"
    with Server(bin_path, db, "--pause-at", "wal-sync:2", "--pinned-views", "1") as srv:
        with srv.connect() as writer, srv.connect() as reader, srv.connect() as pin:
            seed(reader)
            delivery, _, _, _ = poll(reader, "watch", 1)
            reader.req(f"ACK watch {delivery}")
            assert pin.req("PIN") == ["PIN", "1"]
            assert reader.line("PIN").startswith("ERR BUSY ")
            with ThreadPoolExecutor(max_workers=2) as pool:
                future = pool.submit(writer.req, NEXT)
                try:
                    wait_paused(reader, "wal-sync")
                    assert reader.req("MULTIGET a:78 b:78") == ["MULTIGET", "1", "1:41", "1:42"]
                    assert reader.req("WAIT 1 0") == ["WAIT", "1"]
                    assert poll(reader, "watch", 5)[:3] == (0, 1, 1)
                finally:
                    assert reader.req("RESUME") == ["RESUME", "1"]
                assert future.result(timeout=8) == ["BATCH", "2", "0", "2"]
            assert reader.req("WAIT 1 100") == ["WAIT", "2"]
            assert poll(reader, "watch", 3)[3] == ["2,s2,P:a:78:43,P:b:78:44"]
            assert pin.req("GET b 78") == ["GET", "1", "1:42"]
            pin.req("UNPIN")
            assert reader.req("PIN") == ["PIN", "2"]
    print("public commit publication boundary, wakeup and bounded pinned views: OK", flush=True)


def verify_history(bin_path, root):
    db = root / "history"
    with Server(bin_path, db, "--segment-bytes", "512") as srv:
        with srv.connect() as conn, srv.connect() as auditor:
            seed(conn)
            assert conn.req(NEXT) == ["BATCH", "2", "0", "2"]
            assert conn.req("BATCH t3 P:b:7a:46")[1] == "3"
            # The first page pins the cutoff at the published sequence.
            scanned, pinned, observed, more, txs = history_page(auditor, 0, "*", "a", 1)
            assert (scanned, pinned, observed, more) == (1, 3, 3, "1")
            assert txs == ["1,s1,0,P:a:78:41,P:b:78:42"]
            # New commit, a family flush and WAL rolls while the run is open.
            assert conn.req("BATCH t4 P:a:79:ff")[1] == "4"
            conn.req("FLUSH b")
            # The pinned cutoff keeps commit 4 out of this run's second page.
            scanned, pinned, observed, more, txs = history_page(auditor, scanned, pinned, "a", 1)
            assert (scanned, pinned, observed, more) == (3, 3, 4, "0")
            assert txs == ["2,s2,0,P:a:78:43,P:b:78:44"]
            # A family selection returns complete cross-family batches.
            scanned, pinned, _, more, txs = history_page(auditor, 0, 3, "b", 8)
            assert (scanned, more) == (3, "0")
            assert txs == ["1,s1,0,P:a:78:41,P:b:78:42", "2,s2,0,P:a:78:43,P:b:78:44",
                           "3,t3,0,P:b:7a:46"]
            # Failed reads do not disturb the active store.
            assert auditor.line("HISTORY 0 * nope 8").startswith("ERR MISSING ")
            assert auditor.line("HISTORY 9 * * 8").startswith("ERR INVALID ")
            assert conn.req("BATCH t5 P:b:7b:47")[1] == "5"
        out = subprocess.check_output(
            [bin_path, "history", "--address", f"{srv.address[0]}:{srv.address[1]}",
             "--after", "0", "--through", "3", "--families", "a", "--page", "1"], text=True)
        assert out == (
            "WINDOW latest=5 scanned_through=1 more=1 commits=1\n"
            "COMMIT 1 s1 0 2\n"
            "OP 1 0 a 78 PUT 41\n"
            "OP 1 1 b 78 PUT 42\n"
            "WINDOW latest=5 scanned_through=3 more=0 commits=1\n"
            "COMMIT 2 s2 0 2\n"
            "OP 2 0 a 78 PUT 43\n"
            "OP 2 1 b 78 PUT 44\n"
        )
    print("public online history pages hold one fixed cutoff: OK", flush=True)


def verify_history_publication(bin_path, root):
    db = root / "history-publication"
    with Server(bin_path, db, "--pause-at", "wal-sync:2") as srv:
        with srv.connect() as writer, srv.connect() as auditor:
            writer.req("CREATE a")
            writer.req("BATCH t1 P:a:78:41")
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(writer.req, "BATCH t2 P:a:78:42")
                try:
                    wait_paused(auditor, "wal-sync")
                    # Synced in the WAL but not yet published: must not appear.
                    scanned, pinned, observed, more, txs = history_page(auditor, 0, "*", "*", 8)
                    assert (scanned, pinned, observed, more) == (1, 1, 1, "0")
                    assert txs == ["1,t1,0,P:a:78:41"]
                finally:
                    auditor.req("RESUME")
                assert future.result(timeout=8)[1] == "2"
            _, pinned, observed, _, txs = history_page(auditor, 0, "*", "*", 8)
            assert (pinned, observed) == (2, 2) and len(txs) == 2
    print("public history hides batches not yet published: OK", flush=True)


def main():
    cli = argparse.ArgumentParser()
    cli.add_argument("--bin", type=Path, required=True)
    args = cli.parse_args()
    executable = args.bin.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="cedarspan-public-") as work:
        root = Path(work)
        for check in [verify_base, verify_wal, verify_tables, verify_overlap, verify_consumer,
                      verify_worker, verify_visibility, verify_history, verify_history_publication]:
            check(executable, root)


if __name__ == "__main__":
    main()
