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


def store_identity(conn):
    fields = conn.req("IDENTITY")
    assert fields[:1] == ["IDENTITY"] and len(fields) == 2
    text = fields[1]
    assert len(text) == 32 and all(c in "0123456789abcdef" for c in text)
    return text


def address_of(server):
    return f"{server.address[0]}:{server.address[1]}"


def delivery_files(spool):
    return sorted(path.name for path in spool.glob("delivery-*.log"))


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


def verify_store_binding(bin_path, root):
    # Two independent libraries reuse the same subscription name and delivery
    # numbers and hold byte-identical first pages. The spool directory must be
    # bound to the library's stable identity, not just the source/sub names.
    lib_a = root / "binding-a"
    lib_b = root / "binding-b"
    spool = root / "binding-spool"
    identities = {}
    for label, db in (("a", lib_a), ("b", lib_b)):
        with Server(bin_path, db) as srv, srv.connect() as conn:
            seed(conn)
            identities[label] = store_identity(conn)
    id_a, id_b = identities["a"], identities["b"]
    assert id_a != id_b

    consume_args = [
        bin_path, "consume", "--sub", "watch", "--source", "local", "--out", str(spool),
    ]
    first_page = "1,s1,P:a:78:41,P:b:78:42"
    first_names = ["delivery-00000000000000000001.log"]

    # Consume library A into the shared directory: one durable file, page acked.
    with Server(bin_path, lib_a) as srv:
        first = subprocess.run(
            [*consume_args, "--address", address_of(srv)], capture_output=True, text=True,
        )
        assert first.returncode == 0, first.stderr
        assert first.stdout.splitlines() == ["CONFIRMED 1 1 1", "IDLE 1"], first.stdout
    assert delivery_files(spool) == first_names
    assert first_page.encode() in (spool / first_names[0]).read_bytes()

    # Switch the target to independent library B while reusing the old spool
    # directory and the identical source/sub arguments. Even though B's page
    # is the same bytes and has the same delivery number, the run must fail
    # closed before POLL/ACK and must leave B's page pending.
    with Server(bin_path, lib_b) as srv:
        wrong = subprocess.run(
            [*consume_args, "--address", address_of(srv)], capture_output=True, text=True,
        )
        assert wrong.returncode != 0
        assert "CONFLICT" in wrong.stderr
        assert id_a in wrong.stderr and id_b in wrong.stderr, wrong.stderr
        assert delivery_files(spool) == first_names
        with srv.connect() as conn:
            assert store_identity(conn) == id_b
            delivery, through, observed, entries = poll(conn, "watch", 1)
            assert (delivery, through, observed) == (1, 1, 1)
            assert entries == [first_page]
            record = [item for item in conn.req("SUBS") if item.startswith("S:watch:")][0].split(":")
            assert record[2:8] == ["0", "0", "1", "1", "1", "a"]

    # Library A reopens at a different address (the harness picks an ephemeral
    # port each start); the original directory still binds and continues reading.
    with Server(bin_path, lib_a) as srv, srv.connect() as writer:
        assert store_identity(writer) == id_a
        assert writer.req(NEXT) == ["BATCH", "2", "0", "2"]
        continued = subprocess.run(
            [*consume_args, "--address", address_of(srv)], capture_output=True, text=True,
        )
        assert continued.returncode == 0, continued.stderr
        assert continued.stdout.splitlines() == ["CONFIRMED 2 2 1", "IDLE 2"], continued.stdout
    second_names = first_names + ["delivery-00000000000000000002.log"]
    assert delivery_files(spool) == second_names

    # A normal same-source retry at yet another address only observes the
    # confirmed position: no new file and no progress regression.
    with Server(bin_path, lib_a) as srv:
        retry = subprocess.run(
            [*consume_args, "--address", address_of(srv)], capture_output=True, text=True,
        )
        assert retry.returncode == 0, retry.stderr
        assert retry.stdout.splitlines() == ["IDLE 2"], retry.stdout
    assert delivery_files(spool) == second_names

    # A lost confirmation reply at the feed boundary still yields exactly one
    # file for the new delivery and the retry converges at the same position.
    with Server(bin_path, lib_a, "--crash-at", "feed-sync:2") as crashed:
        with crashed.connect() as writer:
            assert writer.req("BATCH s3 P:a:78:50 P:b:78:51") == ["BATCH", "3", "0", "2"]
        lost = subprocess.run(
            [*consume_args, "--address", address_of(crashed)], capture_output=True, text=True,
        )
        assert lost.returncode != 0
        crashed.check_exit()
    third_names = second_names + ["delivery-00000000000000000003.log"]
    assert delivery_files(spool) == third_names
    with Server(bin_path, lib_a) as srv:
        retry = subprocess.run(
            [*consume_args, "--address", address_of(srv)], capture_output=True, text=True,
        )
        assert retry.returncode == 0, retry.stderr
        assert retry.stdout.splitlines() == ["IDLE 3"], retry.stdout
        with srv.connect() as conn:
            assert store_identity(conn) == id_a
            record = [item for item in conn.req("SUBS") if item.startswith("S:watch:")][0].split(":")
            assert record[2:5] == ["3", "3", "0"]
    assert delivery_files(spool) == third_names

    # Library B was never confirmed through the borrowed directory.
    with Server(bin_path, lib_b) as srv, srv.connect() as conn:
        assert store_identity(conn) == id_b
        delivery, through, _, entries = poll(conn, "watch", 1)
        assert (delivery, through) == (1, 1) and entries == [first_page]
    print("public store identity binding across libraries, address-stable continuation and retry dedup: OK", flush=True)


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


def main():
    cli = argparse.ArgumentParser()
    cli.add_argument("--bin", type=Path, required=True)
    args = cli.parse_args()
    executable = args.bin.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="cedarspan-public-") as work:
        root = Path(work)
        for check in [verify_base, verify_wal, verify_tables, verify_overlap, verify_consumer,
                      verify_store_binding, verify_worker, verify_visibility]:
            check(executable, root)


if __name__ == "__main__":
    main()
