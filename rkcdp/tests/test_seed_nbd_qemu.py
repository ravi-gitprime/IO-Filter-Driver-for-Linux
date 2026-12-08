#!/usr/bin/env python3
"""3.2-58: rkcdp-seed at the TLS only site, against a real QEMU and a real
qemu-nbd. The share is "at the other manager": a directory only the remote
shell touches; QEMU's backup job writes to qemu-nbd's export of the .part
through a forward (here a plain TCP relay standing in for kvmdr-receiver
--seed-forward and 8445). The seed is the disk exactly as it was when the
job started though the guest keeps writing; it is sparse; seed.json-style
meta lands on the share; a failed seed leaves no .part, no qemu-nbd, no
forward, and no job or node in QEMU."""
import importlib.util
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, HERE)
spec = importlib.util.spec_from_file_location("seedtool", os.path.join(os.path.dirname(HERE), "rkcdp-seed.py"))
T = importlib.util.module_from_spec(spec)
spec.loader.exec_module(T)
import rkseed as S  # noqa: E402
import test_seed_qemu as Q  # noqa: E402  (QEMU harness: vm, writer, snapshot_now)

Q.T = T
# 3.2-69: the seed's own NBD writer, run as rkcdp-seed --nbd-serve
T.NBD_SERVE_CMD = [sys.executable, os.path.join(os.path.dirname(HERE), "rkcdp-seed.py")]


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class Relay:
    """Stands in for kvmdr-receiver --seed-forward: bind_ip:FWD_PORT -> 127.0.0.1:NBD_PORT."""

    def __init__(self):
        self.bind_ip, self.srv, self.started, self.stopped = "127.0.0.1", None, 0, 0

    def start(self):
        self.started += 1
        self.srv = socket.socket()
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind((self.bind_ip, T.FWD_PORT))
        self.srv.listen(4)
        threading.Thread(target=self._accept, daemon=True).start()
        return self

    def _accept(self):
        while True:
            try:
                c, _ = self.srv.accept()
            except OSError:
                return
            u = socket.create_connection(("127.0.0.1", T.NBD_PORT))
            for a, b in ((c, u), (u, c)):
                threading.Thread(target=self._pipe, args=(a, b), daemon=True).start()

    @staticmethod
    def _pipe(a, b):
        try:
            while True:
                d = a.recv(1 << 16)
                if not d:
                    break
                b.sendall(d)
        except OSError:
            pass
        finally:
            for x in (a, b):
                try:
                    x.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def stop(self):
        self.stopped += 1
        if self.srv:
            try:
                self.srv.shutdown(socket.SHUT_RDWR)     # wakes accept()
            except OSError:
                pass
            self.srv.close()
            self.srv = None


def nbd_running():
    return os.path.exists(T.NBD_PID)


def run(style):
    tmp = tempfile.mkdtemp(dir=os.environ.get("TMPDIR"))
    T.NBD_PID = os.path.join(tmp, "nbd.pid")
    T.NBD_PORT, T.FWD_PORT = free_port(), free_port()
    q, mon, src = Q.vm(tmp, style)
    try:
        nd = os.path.join(tmp, "share", "_kvmdr", "rkcdp", "mgr1")   # the other manager's share
        shell = []

        def peer_sh(script, timeout=120):
            shell.append(script)
            r = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=timeout)
            if r.returncode != 0:
                raise RuntimeError(r.stderr.strip())
            return r.stdout
        remote = T.Remote("tgt1", run_sh=peer_sh)
        remote.sh("mkdir -p %s" % nd)
        phases = []

        # --- a failed seed: the poll dies mid-copy
        class Boom(Exception):
            pass
        calls = {"n": 0}

        def flaky(cmd, **a):
            if cmd == "query-jobs":
                calls["n"] += 1
                if calls["n"] == 2:
                    raise Boom("lost the host mid-copy")
            return mon(cmd, **a)
        fw = Relay()
        try:
            T.take_seed(nd, flaky, lambda s: remote.sh(s), "scsi0", 384 << 20, {"node": "mgr1"},
                        lambda *a, **k: phases.append(a[0]), poll=0.05, remote=remote, forward=fw)
            raise AssertionError("expected failure")
        except Boom:
            pass
        assert not [n for n in os.listdir(nd) if n.endswith(".part") or n.endswith(".raw")]
        assert not nbd_running(), "failed seed left qemu-nbd running"
        assert fw.started == 1 and fw.stopped == 1, "failed seed left the forward running"
        assert not [n for n in mon("query-named-block-nodes") if n["node-name"] == T.TARGET]

        # --- the real seed through NBD, guest writing throughout
        stop, wlog = threading.Event(), []
        before = {}
        orig = T.run_backup

        def wrapped(m, s, part, size, progress, **kw):
            assert kw.get("nbd") == ("127.0.0.1", T.FWD_PORT), kw
            stop.set()
            th.join()
            before["img"] = Q.snapshot_now(mon, src)
            n0 = len(wlog)
            stop.clear()
            th2 = threading.Thread(target=Q.writer, args=(mon, stop, wlog))

            def m2(cmd, **a):
                if cmd == "blockdev-add":
                    before["file"] = a["file"]
                if cmd == "blockdev-backup":
                    a["speed"] = 96 << 20
                r = m(cmd, **a)
                if cmd == "blockdev-backup":
                    th2.start()
                return r
            try:
                return orig(m2, s, part, size, progress, **kw)
            finally:
                stop.set()
                if th2.is_alive():
                    th2.join()
                before["writes_during"] = len(wlog) - n0
        T.run_backup = wrapped
        th = threading.Thread(target=Q.writer, args=(mon, stop, wlog))
        th.start()
        fw = Relay()
        try:
            final, t_point = T.take_seed(nd, mon, lambda s: remote.sh(s), "scsi0", 384 << 20,
                                         {"node": "mgr1", "vm": {"mem_mb": 1}},
                                         lambda *a, **k: phases.append(a[0]), poll=0.05, remote=remote, forward=fw)
        finally:
            T.run_backup = orig
            stop.set()
        assert before["file"]["driver"] == "nbd" and before["file"]["export"] == T.NBD_EXPORT, before["file"]
        got = open(final, "rb").read()
        assert before["writes_during"] > 20, before["writes_during"]
        assert got == before["img"], "seed is not the disk at the job's start"
        meta = S.load_json(final[:-4] + ".json")
        assert meta["file"] == os.path.basename(final) and meta["vm"] == {"mem_mb": 1}
        used = os.stat(final).st_blocks * 512
        assert used < (384 << 20) // 2, "seed not sparse: %d bytes allocated" % used
        assert not [n for n in os.listdir(nd) if n.endswith(".part")]
        assert not nbd_running() and fw.started == 1 and fw.stopped == 1
        assert not [n for n in mon("query-named-block-nodes") if n["node-name"] == T.TARGET]
        assert any("--nbd-serve" in s for s in shell) and any("mv -n" in s for s in shell)
        print("ok %-8s NBD seed == disk at job start; %d guest writes during the copy; %d MiB allocated; "
              "failed seed left nothing" % (style, before["writes_during"], used >> 20))
    finally:
        try:
            mon("quit")
        except Exception:
            pass
        q.wait()
        subprocess.run(["bash", "-c", "kill $(cat %s) 2>/dev/null" % T.NBD_PID])
        shutil.rmtree(tmp)


def local_mode(style):
    """3.2-60: the share is on this manager, the host has none: this
    manager's own qemu-nbd through HostRelay (only the host may connect)."""
    tmp = tempfile.mkdtemp(dir=os.environ.get("TMPDIR"))
    T.NBD_PID = os.path.join(tmp, "nbd.pid")
    T.NBD_PORT, T.FWD_PORT = free_port(), free_port()
    q, mon, src = Q.vm(tmp, style)
    try:
        nd = os.path.join(tmp, "replication", "_kvmdr", "rkcdp", "tgt1")
        os.makedirs(nd)
        store = T.Remote(None, run_sh=T.local_sh)
        # a stranger is refused, the host (127.0.0.1 here) gets through
        r = T.HostRelay("127.0.0.1", "10.9.9.9").start()
        c = socket.create_connection(("127.0.0.1", T.FWD_PORT)); c.settimeout(3)
        assert c.recv(1) == b"", "a connection from another address must be closed"
        c.close(); r.stop()
        before = {}
        orig = T.run_backup

        def wrapped(m, s, part, size, progress, **kw):
            before["img"] = Q.snapshot_now(mon, src)
            assert kw.get("nbd") == ("127.0.0.1", T.FWD_PORT)
            return orig(m, s, part, size, progress, **kw)
        T.run_backup = wrapped
        fw = T.HostRelay("127.0.0.1", "127.0.0.1")
        msgs = []
        jobs = []

        def mon_rec(cmd, **args):
            if cmd == "blockdev-backup":
                jobs.append(args)
            if cmd == "query-jobs" and jobs:
                # 3.2-62: QEMU itself holds the job to the cap
                b = [j for j in (mon("query-block-jobs") or []) if j.get("device") == T.JOB]
                if b:
                    jobs[0]["qemu_speed"] = b[0].get("speed")
            return mon(cmd, **args)
        try:
            final, _ = T.take_seed(nd, mon_rec, lambda s: store.sh(s), "scsi0", 384 << 20, {"node": "tgt1"},
                                   lambda *a, **k: msgs.append(a[2] if len(a) > 2 else k.get("msg", "")),
                                   poll=0.05, remote=store, forward=fw, max_mbps=64)
        finally:
            T.run_backup = orig
        assert open(final, "rb").read() == before["img"], "local NBD seed is not the disk at the job's start"
        assert not nbd_running() and fw.srv is None
        assert any("through this manager" in (m or "") for m in msgs), msgs
        assert jobs and jobs[0]["speed"] == 64 << 20 and jobs[0].get("qemu_speed") == 64 << 20, jobs
        print("ok %-8s local NBD (share here, host without it): seed == disk; strangers refused" % style)
    finally:
        try:
            mon("quit")
        except Exception:
            pass
        q.wait()
        subprocess.run(["bash", "-c", "kill $(cat %s) 2>/dev/null" % T.NBD_PID])
        shutil.rmtree(tmp)


def no_leak():
    """3.2-65: the seed forward fails to start (8 Dec 2026: the receiver's
    argument bug): qemu-nbd is stopped and the .part removed, nothing left."""
    tmp = tempfile.mkdtemp(dir=os.environ.get("TMPDIR"))
    T.NBD_PID = os.path.join(tmp, "nbd.pid")
    T.NBD_PORT, T.FWD_PORT = free_port(), free_port()
    try:
        nd = os.path.join(tmp, "replication", "_kvmdr", "rkcdp", "src1")
        os.makedirs(nd)
        store = T.Remote(None, run_sh=T.local_sh)

        class BadForward:
            bind_ip = "127.0.0.1"
            def start(self):
                raise RuntimeError("seed forward through 8445 did not start: ValueError")
            def stop(self):
                pass
        try:
            T.take_seed(nd, lambda *a, **k: [], lambda s: store.sh(s), "scsi0", 64 << 20, {"node": "src1"},
                        lambda *a, **k: None, poll=0.05, remote=store, forward=BadForward())
            assert False, "must raise"
        except RuntimeError as e:
            assert "did not start" in str(e)
        assert not nbd_running(), "qemu-nbd left running after the forward failed"
        assert not [f for f in os.listdir(nd) if f.endswith(".part")], os.listdir(nd)
        print("ok no-leak: forward failed to start: qemu-nbd stopped, .part removed")
    finally:
        subprocess.run(["bash", "-c", "kill $(cat %s) 2>/dev/null" % T.NBD_PID])
        shutil.rmtree(tmp)


def heartbeat():
    """3.2-67: a slow seed (1% of 40 GB takes 100 s here) still writes
    seed.json at least every HEARTBEAT_SEC; the console calls one silent
    for 60 s dead."""
    t, done, started, total = [0.0], [0], [False], 40 << 30

    def mon(cmd, **k):
        if cmd == "blockdev-backup":
            started[0] = True
            return {}
        if cmd == "query-jobs":
            if not started[0]:
                return []
            done[0] += int(total * 0.001)
            st = "concluded" if done[0] >= total * 0.02 else "running"
            return [{"id": T.JOB, "current-progress": done[0] if st == "running" else total,
                     "total-progress": total, "status": st}]
        if cmd == "query-named-block-nodes":
            return []
        return {}
    writes = []
    T.run_backup(mon, "src", "/x", total, lambda ph, pct, msg, **kw: writes.append(t[0]), poll=10,
                 clock=lambda: t[0], sleep=lambda s: t.__setitem__(0, t[0] + 10))
    gap = max(b - a for a, b in zip(writes, writes[1:]))
    assert gap <= T.HEARTBEAT_SEC + 10 < 60, gap
    print("ok heartbeat: slow seed writes seed.json every %d s at most" % gap)


def writer():
    """3.2-69: the writer against real qemu-io over NBD: data lands, zeros are
    not written (the file stays sparse), zeros over data already written are
    written, reads match, a flush works."""
    tmp = tempfile.mkdtemp(dir=os.environ.get("TMPDIR"))
    try:
        f = os.path.join(tmp, "s.raw.part")
        subprocess.run(["truncate", "-s", "512M", f], check=True)
        pid = os.path.join(tmp, "w.pid")
        port = free_port()
        subprocess.run(T.NBD_SERVE_CMD + ["--nbd-serve", f, "--pid-file", pid, "--port", str(port)], check=True)
        uri = "nbd://127.0.0.1:%d/seed" % port
        def io(cmd):
            r = subprocess.run(["qemu-io", "-f", "raw", "-c", cmd, uri], capture_output=True, text=True)
            assert r.returncode == 0 and "error" not in (r.stdout + r.stderr).lower(), (cmd, r.stdout, r.stderr)
        io("write -P 0xab 0 1M")                 # data
        io("write -z -u 64M 300M")               # zeros, never written: skipped
        io("write -P 0 400M 50M")                # an all-zero WRITE: skipped
        io("write -P 0xcd 500M 64k")             # data
        io("write -z 500M 64k")                  # zeros over data: written
        io("flush")
        io("read -P 0xab 0 1M")
        io("read -P 0 64M 300M")
        io("read -P 0 500M 64k")
        subprocess.run(["bash", "-c", "kill $(cat %s); while kill -0 $(cat %s) 2>/dev/null; do sleep 0.1; done" % (pid, pid)])
        data = open(f, "rb")
        data.seek(500 << 20)
        assert data.read(65536) == bytes(65536), "zeros over data must be written"
        used = os.stat(f).st_blocks * 512
        assert used < (8 << 20), "zeros were written: %d bytes allocated" % used
        print("ok writer: data kept, zeros skipped (%d KiB allocated of 512 MiB), zeros over data written" % (used >> 10))
    finally:
        shutil.rmtree(tmp)


def cap():
    """3.2-62: the cap comes from rkcdp.conf; 0 turns it off; a bad value
    keeps the default. qemu-nbd writes through."""
    assert T.seed_max_mbps({}) == T.SEED_MAX_MBPS == 100
    assert T.seed_max_mbps({"seed_max_mbps": 40}) == 40
    assert T.seed_max_mbps({"seed_max_mbps": 0}) == 0
    assert T.seed_max_mbps({"seed_max_mbps": "x"}) == 100
    src = open(os.path.join(os.path.dirname(HERE), "rkcdp-seed.py")).read()
    assert "os.fdatasync(self.fd)" in src and "SYNC_EVERY = 64 << 20" in src
    print("ok cap: seed_max_mbps from rkcdp.conf, the writer syncs every 64 MiB")


def where():
    """3.2-60: the share is here when its path is on a mount other than /;
    the other manager comes from kvmdr.conf, not the receiver's state."""
    fm = lambda out: (lambda c: subprocess.CompletedProcess(c, 0, out, ""))  # noqa: E731
    assert T.share_here("/replication/_kvmdr/rkcdp", run=fm("/replication\n")) is True
    assert T.share_here("/replication/_kvmdr/rkcdp", run=fm("/\n")) is False
    tmp = tempfile.mkdtemp()
    conf = os.path.join(tmp, "kvmdr.conf")
    open(conf, "w").write("[database]\nhost_primary = sourcega32\nhost_failover = targetga32\n")
    assert T.other_manager(conf, os.path.join(tmp, "none"), mine={"sourcega32", "192.168.1.217"}) == "targetga32"
    assert T.other_manager(conf, os.path.join(tmp, "none"), mine={"targetga32"}) == "sourcega32"
    open(conf, "w").write("[database]\nhost_primary =\nhost_failover =\n")
    st = os.path.join(tmp, "s.json")
    S.write_json(st, {"offsite": True, "peer": "10.0.0.2"})
    assert T.other_manager(conf, st, mine=set()) == "10.0.0.2"
    shutil.rmtree(tmp)
    print("ok where: share here by mount, other manager from kvmdr.conf (state as fallback)")


def offsite():
    tmp = tempfile.mkdtemp()
    p = os.path.join(tmp, "s.json")
    S.write_json(p, {"offsite": True, "peer": "10.0.0.2"})
    assert T.offsite_peer(p) == "10.0.0.2"
    S.write_json(p, {"offsite": False, "peer": "10.0.0.2"})
    assert T.offsite_peer(p) is None
    assert T.offsite_peer(os.path.join(tmp, "missing")) is None
    shutil.rmtree(tmp)
    print("ok offsite: the other manager only at the TLS only site")


if __name__ == "__main__":
    offsite()
    where()
    cap()
    writer()
    heartbeat()
    no_leak()
    for style in ("drive", "blockdev"):
        run(style)
        local_mode(style)
