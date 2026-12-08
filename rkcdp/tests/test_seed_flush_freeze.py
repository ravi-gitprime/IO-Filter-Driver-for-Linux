#!/usr/bin/env python3
"""3.2-75: QEMU sends the writer a FLUSH at the end of the backup and holds
the VM's own disk until it is answered. The writer must answer at once (the
seed is made durable after, when the writer stops). Real QEMU, a guest that
keeps writing, the share's fsync slowed to 15 s: the guest's writes must not
wait (8 Dec 2026: targetga32 froze 11 minutes), and the data must be durable
once the writer has stopped."""
import os, sys, time, threading, tempfile, struct
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE); sys.path.insert(0, os.path.dirname(HERE))
import test_seed_qemu as Q
T = Q.T
_fsync = os.fsync
syncs = []
def slow_fsync(fd):
    time.sleep(15); syncs.append(time.time()); return _fsync(fd)
tmp = tempfile.mkdtemp(dir="/var/tmp")
q, mon, src = Q.vm(tmp, "blockdev")
try:
    mon("cont")
    part = os.path.join(tmp, "seed.part"); open(part, "w").truncate(Q.SIZE)
    w = T.ZeroSkipWriter(part, port=0); threading.Thread(target=w.serve, daemon=True).start()
    lat, stop = [], threading.Event()
    def probe():
        while not stop.is_set():
            t = time.time()
            mon("human-monitor-command", **{"command-line": 'qemu-io -d scsi0 "write -P 0x33 0 4096"'})
            lat.append(time.time() - t); time.sleep(0.2)
    threading.Thread(target=probe, daemon=True).start()
    T.os.fsync = slow_fsync
    t0 = time.time()
    T.run_backup(mon, "f9c04b", part, Q.SIZE, lambda *a, **k: None, poll=0.2, nbd=("127.0.0.1", w.port), max_mbps=64)
    took = time.time() - t0
    stop.set(); time.sleep(0.5)
    ok1 = max(lat) < 2 and took < 15
    print(("ok" if ok1 else "FAIL") + " final flush answered at once: guest writes waited at most %.1f s, backup %.1f s" % (max(lat), took))
    w.stop_ev.set()                           # the writer stops: close() fsyncs (slowed: 15 s)
    for _ in range(40):
        if syncs:
            break
        time.sleep(0.5)
    T.os.fsync = _fsync
    ok2 = len(syncs) >= 1
    print(("ok" if ok2 else "FAIL") + " durable when the writer stops (fsync on close)")
    sys.exit(0 if ok1 and ok2 else 1)
finally:
    T.os.fsync = _fsync
    q.kill()
