#!/usr/bin/env python3
"""Kill a real server at each step of writing and loading a snapshot, and
check every acknowledged write after each kill. macOS only: it reads the
server's stack with `sample`.

  zig build && scripts/snapshot-kill-test.py --mode sync --rounds 5
  zig build && scripts/snapshot-kill-test.py --mode async_flush --rounds 5
  zig build && scripts/snapshot-kill-test.py --mode async_flush --keys 8 --only root

A kill counts for a step only if it landed there: the server is frozen
(SIGSTOP), the step is read from its snapshot files or its stack, and only then
is it killed, still frozen. Found elsewhere, it runs on or is started again. A
step short of --rounds kills fails the run.

After each kill the server starts with snapshots = "on", must say it started from
the newest snapshot that has a root (or, with none, replayed the whole log), and
every key is read back. Each value names the write that made it.
  sync         no acknowledged write may be missing.
  async_flush  may lose the newest writes, acknowledged before a background
               flush put them on disk. A shard starts one at most a second
               after the last (the task `segment_flush`, registered in
               src/node/shard.zig), so on a disk that keeps up a write waits a
               second and a flush. This test allows a second for the flush, its own
               figure and no promise of the code's: one acknowledged more than 2 s before the
               kill may not be missing, nor one older than a write that
               survived. Not `async_flush_bound_seconds`: that counts from a
               flush that failed, and none here does.

After the first kill at each step, a copy of the data starts with snapshots =
"off" too and replays the whole log: every key must read back the same from both,
value and version.

What it can't show: a missing fsync. The kernel keeps what a killed process
wrote; only a power cut loses that. The unit tests hold the order of the syncs.

--mode async_flush --keys 8 is what holds the writer's wait for its log: with
560 keys a snapshot takes longer to write than the second between flushes, so
the log is on disk before the root with or without the wait.

--judge sync on an async_flush server is the test of the test: it must fail.
Needs a Debug build: an optimized one's stack lacks the steps' names.
"""
import argparse, os, random, re, shutil, signal, subprocess as sp, sys, threading, time

ap = argparse.ArgumentParser()
ap.add_argument("--mode", choices=["sync", "async_flush"], required=True)
ap.add_argument("--judge", choices=["sync", "async_flush"])
ap.add_argument("--rounds", type=int, default=5, help="kills wanted at each step")
ap.add_argument("--seed", type=int, default=1)
ap.add_argument("--flo", default="zig-out/bin/flo")
ap.add_argument("--keys", type=int, default=560, help="keys written, at least 8; with few a snapshot is written faster than the log is flushed")
ap.add_argument("--only", help="one step, by a part of its name")
args = ap.parse_args()
JUDGE = args.judge or args.mode
FLO = os.path.abspath(args.flo)
R = random.Random(args.seed)
DIR = f"/tmp/flo-snapshot-kill-{os.getpid()}"
DATA, LOG, CONFIG = DIR + "/data", DIR + "/log", DIR + "/flo.toml"
SNAPS, SEGS = DATA + "/00000/snapshots", DATA + "/00000/segs"
COPY, OFF_CONFIG = DIR + "/copy", DIR + "/off.toml"
WRITERS, KEYS, SIZE = 8, args.keys, 100 << 10
FLUSH_EVERY_S = 1.0  # the task `segment_flush`, src/node/shard.zig
MAY_LOSE_S = FLUSH_EVERY_S + 1.0  # and one flush, on a busy machine

WRITE_STEPS = {
    "a piece written, no root yet": lambda was, now: any(p and not r and not t and s not in was for s, (r, t, p) in now.items()),
    "root written, not yet renamed": lambda was, now: any(t and s not in was for s, (r, t, p) in now.items()),
    "root renamed, the old snapshot not yet deleted": lambda was, now: any(r and s not in was for s, (r, _, _) in now.items()) and sum(r for r, _, _ in now.values()) >= 3,
    "an old snapshot half deleted": lambda was, now: any(s in now and was[s][0] and not now[s][0] for s in was),
}
START_STEPS = {
    "start: checking the snapshot": "snapshot_load.check",
    "start: filling the state from it": "snapshot_load.fill",
    "start: replaying the log after it": "replaySegments",
}
# Under sync nothing outside the server says it took a write before the flush
# that acknowledges it, so there the step claims no more than the files show.
FIRST_FLUSH = "started, clients writing, nothing flushed yet" if args.mode == "sync" else "started, a write taken but none flushed yet"
STEPS = [s for s in [*WRITE_STEPS, *START_STEPS, FIRST_FLUSH] if not args.only or args.only in s]
if not STEPS:
    ap.error(f"--only {args.only!r} names no step")


class Failed(Exception):
    pass


class Server:
    """One process this script started; only ever signalled by its own pid."""

    running = []  # every one not yet killed: a check that fails leaves none behind

    def __init__(self, data=DATA, config=CONFIG):
        self.at = os.path.getsize(LOG) if os.path.exists(LOG) else 0
        with open(LOG, "ab") as log:
            self.p = sp.Popen([FLO, "server", "start", "--port", "0", "--data-dir", data, "--config", config, "--shards", "1", "--dev", "--no-dashboard"], stdout=log, stderr=log)
        Server.running.append(self)
        self.began = time.time()
        self.port = None

    def said(self):
        with open(LOG, "rb") as f:
            f.seek(self.at)
            return f.read().decode(errors="replace")

    def ready(self):
        while True:
            if m := re.search(r"Flo server ready on [\d.]+:(\d+)", self.said()):
                self.port, self.took = int(m[1]), time.time() - self.began
                return self
            if self.p.poll() is not None or time.time() - self.began > 120:
                self.kill()
                raise Failed("the server did not start:\n" + self.said()[-3000:])
            time.sleep(0.005)

    def freeze(self):
        os.kill(self.p.pid, signal.SIGSTOP)
        os.waitpid(self.p.pid, os.WUNTRACED)
        self.frozen = time.time()

    def thaw(self):
        os.kill(self.p.pid, signal.SIGCONT)

    def stack(self):
        out = DIR + "/stack"
        sp.run(["sample", str(self.p.pid), "1", "200", "-mayDie", "-file", out], stdout=sp.DEVNULL, stderr=sp.DEVNULL)
        with open(out, errors="replace") as f:
            return f.read()

    def kill(self):
        if self.p.poll() is None:
            self.p.kill()
            self.p.wait()
        if self in Server.running:
            Server.running.remove(self)

    def flo(self, *a):
        return sp.run([FLO, *a, "--endpoint", f"127.0.0.1:{self.port}"], capture_output=True, text=True).stdout.strip()


def snapshots():
    """index -> (has a root, has a root not yet renamed, pieces)"""
    out = {}
    for name in sorted(os.listdir(SNAPS)) if os.path.isdir(SNAPS) else []:
        try:
            files = os.listdir(f"{SNAPS}/{name}")
        except FileNotFoundError:
            continue
        out[int(name)] = ("root" in files, "root.tmp" in files, sum(f.endswith(".piece") for f in files))
    return out


def log_files():
    return sorted((e.name, e.stat().st_size, e.stat().st_mtime_ns) for e in os.scandir(SEGS))


class Writes:
    """Every write sent, by key: [its number, when sent, when acknowledged]."""

    def __init__(self):
        self.of = {f"k{i}": [] for i in range(KEYS)}
        self.n = 0
        self.lock = threading.Lock()

    def value(self, key, n):
        return (f"{key}#{n}#" + "abcdefghij" * (SIZE // 10))[:SIZE]

    def run(self, server, stop, w, rnd):
        while not stop.is_set():
            key = f"k{rnd.randrange(KEYS // WRITERS) * WRITERS + w}"
            with self.lock:
                self.n += 1
                e = [self.n, time.time(), None]
            self.of[key].append(e)
            if re.fullmatch(r"version: \d+", server.flo("kv", "set", key, self.value(key, e[0]))):
                e[2] = time.time()

    def start(self, server):
        stop = threading.Event()
        ts = [threading.Thread(target=self.run, args=(server, stop, w, random.Random(R.random())), daemon=True) for w in range(WRITERS)]
        for t in ts:
            t.start()
        return lambda: (stop.set(), [t.join() for t in ts])

    def check(self, server, killed):
        """(acknowledged writes checked, those missing, the oldest one's age in s)"""
        lost, kept, wrong, checked = [], [], [], 0

        def read(keys):
            nonlocal checked
            for key in keys:
                sent = self.of[key]
                got = server.flo("kv", "get", key)
                m = re.match(rf"{key}#(\d+)#", got)
                at = next((i for i, e in enumerate(sent) if m and e[0] == int(m[1]) and got == self.value(key, e[0])), None)
                acked = [e for e in sent if e[2]]
                if at is None and (m or (got and acked and "not found" not in got.lower())):
                    wrong.append((key, got[:100]))
                missing = [e for e in (sent if at is None else sent[at + 1:]) if e[2]]
                with self.lock:
                    checked += len(acked)
                    lost.extend((e, key) for e in missing)
                    if at is not None:
                        kept.append(sent[at])
                # Held to what survived from here on: it can't be lost later.
                self.of[key] = [] if at is None else [[sent[at][0], sent[at][1], sent[at][2] or killed]]

        keys = list(self.of)
        ts = [threading.Thread(target=read, args=(keys[i::WRITERS],), daemon=True) for i in range(WRITERS)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        if wrong:
            raise Failed(f"keys that read back as nothing written: {wrong[:4]}")
        oldest = max((killed - e[2] for e, _ in lost), default=0)
        if lost and JUDGE == "sync":
            raise Failed(f"{len(lost)} of {checked} acknowledged writes missing, e.g. write {lost[0][0][0]} of {lost[0][1]}")
        if oldest > MAY_LOSE_S:
            raise Failed(f"{len(lost)} acknowledged writes missing, one acknowledged {oldest:.1f} s before the kill")
        if lost and kept and max(e[1] for e in kept) > min(e[2] for e, _ in lost):
            raise Failed("a write is missing though one sent after it was acknowledged survived")
        return checked, len(lost), oldest


def every_key(server):
    """What each key reads back as: its value and version."""
    out, failed = {}, []

    def read(keys):
        for k in keys:
            r = sp.run([FLO, "kv", "get", k, "-o", "json", "--endpoint", f"127.0.0.1:{server.port}"], capture_output=True, text=True)
            out[k] = r.stdout.strip()
            # No such key is an answer; a read that got none is not, though
            # it failed the same on both servers.
            if '"version"' not in out[k] and "not_found/not_found" not in r.stdout + r.stderr:
                failed.append((k, (r.stdout + r.stderr).strip()[:200]))

    keys = [f"k{i}" for i in range(KEYS)]
    ts = [threading.Thread(target=read, args=(keys[i::WRITERS],), daemon=True) for i in range(WRITERS)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    if failed:
        raise Failed(f"{len(failed)} keys could not be read to compare, e.g. {failed[0]}")
    return out


def same_off(killed_copy, on):
    """Hold the server started from its snapshot to one that replays the whole
    log of the same killed data."""
    off = Server(killed_copy, OFF_CONFIG).ready()
    try:
        if "started from the snapshot" in off.said():
            raise Failed("with snapshots off the server started from one")
        a, b = every_key(on), every_key(off)
        held = sum('"version"' in v for v in a.values())
        if not held:
            raise Failed("no key read back with a version")
        if differ := [k for k in a if a[k] != b[k]]:
            raise Failed(f"{len(differ)} keys read back otherwise with snapshots off, e.g. {differ[0]}: {a[differ[0]][-80:]} / {b[differ[0]][-80:]}")
        return held
    finally:
        off.kill()


def back_up(killed, writes):
    """Start after a kill, hold what the server says it started from to the
    files, and check every write."""
    rooted = [s for s, (root, _, _) in snapshots().items() if root]
    server = Server().ready()
    said = re.search(r"started from the snapshot at (\d+), with (\d+) entries after it", server.said())
    if (int(said[1]) if said else None) != (max(rooted) if rooted else None):
        raise Failed(f"snapshots with a root: {rooted}, but the server said: {said and said[0]}")
    return server, f"snapshot {said[1]} + {said[2]} entries" if said else "whole log", writes.check(server, killed)


def kill_writing(step, server, writes):
    """Kill the server, under load, at a step of writing a snapshot. Whether it
    was there, and when it stopped."""
    was, at = snapshots(), WRITE_STEPS[step]
    done, until, slices = writes.start(server), time.time() + 90, 0
    try:
        while time.time() < until:
            now = snapshots()
            if not any(s not in was and (t or r or p) for s, (r, t, p) in now.items()):
                time.sleep(0.0005)
                continue
            # One is being written: on in slices, looking while it stands still.
            if slices == 0 and "piece" in step:
                time.sleep(R.uniform(0, 0.1))
            slices += 1
            server.freeze()
            if at(was, snapshots()):
                server.kill()
                return True, server.frozen
            server.thaw()
            time.sleep(0.0003)
            if slices == 30000:
                was, slices = snapshots(), 0  # missed: the next snapshot
        return False, time.time()
    finally:
        server.kill()
        done()


def kill_starting(step, took):
    """Whether a server killed as it started was at the step."""
    server = Server()
    try:
        time.sleep(R.uniform(0.02, took))
        server.freeze()
        stack = server.stack()
        # Both `check` and `fill` read pieces; a step is in the stack by its own name.
        return START_STEPS[step] in stack
    finally:
        server.kill()


def kill_before_flush(writes):
    server = Server().ready()
    time.sleep(1.5)  # a start appends an entry of its own: that one's flush first
    before, first = log_files(), writes.n
    done = writes.start(server)
    try:
        time.sleep(R.uniform(0.005, 0.03 if args.mode == "sync" else 0.3))
        server.freeze()
        # Under async_flush some are acknowledged by now; under sync none can be.
        took = args.mode == "sync" or (writes.n > first and any(e[0] > first and e[2] for es in writes.of.values() for e in es))
        return took and log_files() == before, server.frozen
    finally:
        server.kill()
        done()


def main():
    passed = False
    # Through `finally`; the threads are daemons, so none holds the exit up.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
    if sys.platform != "darwin":
        sys.exit("macOS only: it reads a frozen server's stack with `sample`")
    os.makedirs(DIR, mode=0o700)
    with open(CONFIG, "w") as f:
        f.write(f'[storage]\ndurability = "{args.mode}"\nsnapshots = "on"\n[metrics]\nenabled = false\n[admin]\nsocket = "{DIR}/a.sock"\n')
    with open(OFF_CONFIG, "w") as f:
        f.write(f'[storage]\ndurability = "{args.mode}"\nsnapshots = "off"\n[metrics]\nenabled = false\n[admin]\nsocket = "{DIR}/b.sock"\n')
    print("binary:", sp.run([FLO, "--version"], capture_output=True, text=True).stdout.strip())
    compared = []
    writes, tally = Writes(), {s: [0, 0, 0, 0, 0.0] for s in STEPS}
    print(f"{args.mode}, judged as {JUDGE}: " + ("no acknowledged write may be missing" if JUDGE == "sync" else f"only the newest writes, acknowledged under {MAY_LOSE_S:.0f} s before the kill, may be missing ({FLUSH_EVERY_S:.0f} s between flushes, from the code; the other {MAY_LOSE_S - FLUSH_EVERY_S:.0f} s is this test's allowance for a flush, not a promise)"), flush=True)
    try:
        server = Server().ready()
        # Two snapshots first: the steps that delete one, or load one, need them.
        done, until = writes.start(server), time.time() + 180
        while sum(r for r, _, _ in snapshots().values()) < 2 and time.time() < until:
            time.sleep(0.05)
        server.kill()
        killed = time.time()
        done()
        server, _, _ = back_up(killed, writes)
        for _ in range(args.rounds):
            for step in STEPS:
                for _ in range(40):
                    if shutil.disk_usage("/tmp").free < 16 << 30:
                        raise Failed("under 16 GB of disk free")
                    if step in WRITE_STEPS:
                        landed, killed = kill_writing(step, server, writes)
                    elif step == FIRST_FLUSH:
                        server.kill()
                        landed, killed = kill_before_flush(writes)
                    else:
                        # Some log for the start to replay, then a kill of no
                        # step's. Nothing is written after it, so what is
                        # missing is held to its time.
                        done = writes.start(server)
                        time.sleep(0.6)
                        server.freeze()
                        killed = server.frozen
                        server.kill()
                        done()
                        landed = kill_starting(step, server.took)
                    t = tally[step]
                    compare = landed and not t[0]
                    if compare:  # a clone: APFS copies no data
                        sp.run(["cp", "-cRp", DATA, COPY], check=True)
                    server, said, (checked, lost, oldest) = back_up(killed, writes)
                    if compare:
                        held = same_off(COPY, server)
                        shutil.rmtree(COPY)
                        compared.append(step)
                        print(f"  {step}: {held} keys the same, value and version, with snapshots off", flush=True)
                    t[0] += landed
                    t[1] += not landed
                    if landed:
                        t[2], t[3], t[4] = t[2] + checked, t[3] + lost, max(t[4], oldest)
                        print(f"  load {os.getloadavg()[0]:.0f}, {step}: then {said}; {checked} acknowledged writes checked, {lost} missing", flush=True)
                        break
        server.kill()
        print(f"\n{'step':<50}{'landed':>7}{'elsewhere':>11}{'checked':>9}{'missing':>9}{'oldest ms':>11}")
        for s, (landed, missed, checked, lost, oldest) in tally.items():
            print(f"{s:<50}{landed:>7}{missed:>11}{checked:>9}{lost:>9}{oldest * 1000:>11.0f}")
        short = [f"{s} ({t[0]})" for s, t in tally.items() if t[0] < args.rounds]
        if short:
            raise Failed(f"fewer than {args.rounds} kills landed at: {', '.join(short)}")
        passed = True
        print(f"RESULT: ok; on and off the same after a kill at {len(compared)} of {len(STEPS)} steps")
    except Failed as e:
        print(f"RESULT: FAILED: {e}")
        return 1
    finally:
        for left in list(Server.running):
            left.kill()
        if passed:
            shutil.rmtree(DIR, ignore_errors=True)
        else:
            print(f"kept: {DIR}")
    return 0


sys.exit(main())
