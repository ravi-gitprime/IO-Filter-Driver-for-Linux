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
        assert any("qemu-nbd" in s for s in shell) and any("mv -n" in s for s in shell)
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
    for style in ("drive", "blockdev"):
        run(style)
