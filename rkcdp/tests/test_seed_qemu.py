#!/usr/bin/env python3
"""rkcdp-seed against a real QEMU: the seed is the disk exactly as it was when
the backup started, though the guest keeps writing during the copy; both disk
styles Proxmox uses (-drive id=drive-scsi0, -blockdev + qdev scsi0); a failed
seed leaves no .part and no job/node in QEMU, and the next one succeeds."""
import importlib.util
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
spec = importlib.util.spec_from_file_location("seedtool", os.path.join(os.path.dirname(HERE), "rkcdp-seed.py"))
T = importlib.util.module_from_spec(spec)
spec.loader.exec_module(T)
import rkseed as S  # noqa: E402

SIZE = 384 << 20


class QMP:
    def __init__(self, path):
        self.lock = threading.Lock()
        self.s = socket.socket(socket.AF_UNIX)
        self.s.connect(path)
        self.f = self.s.makefile("rw")
        self._read()
        self("qmp_capabilities")

    def _read(self):
        while True:
            m = json.loads(self.f.readline())
            if "event" not in m:
                return m

    def __call__(self, cmd, **args):
        with self.lock:
            self.f.write(json.dumps({"execute": cmd, "arguments": args}) + "\n")
            self.f.flush()
            r = self._read()
        if "error" in r:
            raise RuntimeError("%s: %s" % (cmd, r["error"]))
        return r.get("return")


def vm(tmp, style):
    src = os.path.join(tmp, "disk.raw")
    rnd = random.Random(7)
    with open(src, "wb") as f:
        for i in range(SIZE >> 20):             # data, then 3 MiB of zeros, like a real disk's free space
            f.write(rnd.randbytes(1 << 20) if i % 4 == 0 else bytes(1 << 20))
    sock = os.path.join(tmp, "qmp.sock")
    if style == "drive":
        disk = ["-drive", "file=%s,if=none,id=drive-scsi0,format=raw,cache=none,aio=native" % src,
                "-device", "virtio-scsi-pci,id=scsihw0", "-device", "scsi-hd,bus=scsihw0.0,drive=drive-scsi0,id=scsi0"]
    else:
        disk = ["-blockdev", "driver=file,filename=%s,node-name=e3f1a2,cache.direct=on,aio=native" % src,
                "-blockdev", "driver=raw,file=e3f1a2,node-name=f9c04b",
                "-device", "virtio-scsi-pci,id=scsihw0", "-device", "scsi-hd,bus=scsihw0.0,drive=f9c04b,id=scsi0"]
    q = subprocess.Popen(["qemu-system-x86_64", "-machine", "q35", "-nodefaults", "-display", "none", "-S",
                          "-qmp", "unix:%s,server=on,wait=off" % sock] + disk)
    for _ in range(100):
        if os.path.exists(sock):
            break
        time.sleep(0.05)
    return q, QMP(sock), src


def writer(mon, stop, log):
    """The guest keeps writing through its disk device while the seed runs."""
    rnd = random.Random(11)
    k = 0
    while not stop.is_set():
        off = rnd.randrange(SIZE // 65536) * 65536
        mon("human-monitor-command", **{"command-line": 'qemu-io -d scsi0 "write -P 0x%02x %d 65536"' % (k % 250 + 1, off)})
        log.append(off)
        k += 1
        time.sleep(0.005)


def snapshot_now(mon, src):
    """Content of the disk at this instant (QEMU paused, cache=none: the file is it)."""
    mon("human-monitor-command", **{"command-line": 'qemu-io -d scsi0 "flush"'})
    with open(src, "rb") as f:
        return f.read()


def run(style):
    tmp = tempfile.mkdtemp(dir=os.environ.get("TMPDIR"))
    q, mon, src = vm(tmp, style)
    try:
        nd = os.path.join(tmp, "store", "mgr1")
        os.makedirs(nd)
        sh = lambda s: subprocess.run(["bash", "-c", s], check=True, capture_output=True)  # noqa: E731
        phases = []

        # --- a failed seed: the poll dies mid-copy
        class Boom(Exception):
            pass
        calls = {"n": 0}

        def flaky(cmd, **a):
            if cmd == "query-jobs":
                calls["n"] += 1
                if calls["n"] == 2:          # 1st is clear_leftover, 2nd is the first poll
                    raise Boom("lost the host mid-copy")
            return mon(cmd, **a)
        try:
            T.take_seed(nd, flaky, sh, "scsi0", SIZE, {"node": "mgr1"},
                        lambda *a, **k: phases.append(a[0]), poll=0.05)
            raise AssertionError("expected failure")
        except Boom:
            pass
        left = [n for n in os.listdir(nd) if n.endswith(".part") or n.endswith(".raw")]
        assert not left, left
        assert not [j for j in mon("query-jobs") if j["id"] == T.JOB], "failed seed left its job running"
        assert not [n for n in mon("query-named-block-nodes") if n["node-name"] == T.TARGET]
        # the job may still run in QEMU (the host died, not QEMU); the next seed clears it

        # --- the real seed, guest writing throughout
        stop, wlog = threading.Event(), []
        before = {}
        orig = T.run_backup

        def wrapped(m, s, part, size, progress, **kw):
            # capture the disk at the instant the job starts: pause the writer,
            # snapshot, start the job, resume the writer
            stop.set()
            th.join()
            before["img"] = snapshot_now(mon, src)
            n0 = len(wlog)
            stop.clear()
            th2 = threading.Thread(target=writer, args=(mon, stop, wlog))
            orig_add = m

            def m2(cmd, **a):
                if cmd == "blockdev-backup":
                    a["speed"] = 96 << 20       # ~4 s copy, so the guest writes overlap it
                r = orig_add(cmd, **a)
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
        th = threading.Thread(target=writer, args=(mon, stop, wlog))
        th.start()
        try:
            final, t_point = T.take_seed(nd, mon, sh, "scsi0", SIZE, {"node": "mgr1", "vm": {"mem_mb": 1}},
                                         lambda *a, **k: phases.append(a[0]), poll=0.05)
        finally:
            T.run_backup = orig
            stop.set()
        got = open(final, "rb").read()
        after = snapshot_now(mon, src)
        changed = sum(1 for i in range(0, SIZE, 65536) if after[i:i + 65536] != before["img"][i:i + 65536])
        assert before["writes_during"] > 20, before["writes_during"]
        assert changed > 0
        assert got == before["img"], "seed is not the disk at the job's start"
        meta = S.load_json(final[:-4] + ".json")
        assert meta["file"] == os.path.basename(final) and meta["size"] == SIZE and meta["vm"] == {"mem_mb": 1}
        assert [s[1] for s in S.seeds(nd)] == [final]
        used = os.stat(final).st_blocks * 512
        assert used < SIZE // 2, "seed not sparse: %d of %d bytes allocated" % (used, SIZE)
        assert not [n for n in os.listdir(nd) if n.endswith(".part")]
        assert not [j for j in mon("query-jobs") if j["id"] == T.JOB]
        assert not [n for n in mon("query-named-block-nodes") if n["node-name"] == T.TARGET]
        print("ok %-8s seed == disk at job start; %d guest writes (%d MiB of blocks) landed during the copy; "
              "failed seed left nothing; %d of %d MiB allocated" % (style, before["writes_during"], changed >> 4, used >> 20, SIZE >> 20))
    finally:
        try:
            mon("quit")
        except Exception:
            pass
        q.wait()
        shutil.rmtree(tmp)


if __name__ == "__main__":
    for style in ("drive", "blockdev"):
        run(style)
