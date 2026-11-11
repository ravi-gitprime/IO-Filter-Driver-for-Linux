#!/usr/bin/env python3
"""2.5-7 container FO Protection + failback data path, inside a throwaway VM,
with the real kvmdr-bf filter and the real agent code:

  DR volume (ext4 on LVM thin, equal to the source at failover)
  1. ct_fo_loop arms the filter clean (fresh attach: no full re-read)
  2. the "DR container" writes (mounted, files + deletes)
  3. failback: cc_base = thin snapshot of DR while writes continue; the
     snapshot is copied onto the source (the compare-and-copy result)
  4. more DR writes, then DR stops (unmount) and the loop leaves on state
     'failback' (stop acknowledged)
  5. ct_fo_apply applies the FO deltas cut after cc_base - 120 s onto the
     source → source and DR must be byte-identical
  6. reconcile keeps the DR filter while the pair is failover/reverse
Only the database is stubbed (in memory).
"""
import asyncio
import importlib.util
import logging
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

os.environ["KVMDR_LXC"] = "1"
AGENT = os.environ.get("AGENT_DIR", "/home/claude/agent")
REPO = "/home/claude/io-filter-driver-for-linux"
T = "/tmp/kbfo"
sys.path.insert(0, AGENT)


def sh(cmd, check=True):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if check and r.returncode:
        raise SystemExit(f"FAILED: {cmd}\n{r.stdout}{r.stderr}")
    return r.stdout.strip()


ok_all, results = True, []


def ok(c, m):
    global ok_all
    print(("  ok   " if c else "  FAIL ") + m, flush=True)
    ok_all = ok_all and bool(c)


sh(f"rm -rf {T}; mkdir -p {T}")
sh("modprobe dm-thin-pool")
sh(f"truncate -s 600M {T}/pv.img")
loop = sh(f"losetup -f --show {T}/pv.img")
sh(f"pvcreate -q {loop} && vgcreate -q fvg {loop}")
sh("lvcreate -q -L 500M -T fvg/pool")
sh("lvcreate -q -V 96M -T fvg/pool -n src && lvcreate -q -V 96M -T fvg/pool -n dr")
sh("mkfs.ext4 -q /dev/fvg/dr && mkdir -p /mnt/d && mount /dev/fvg/dr /mnt/d")
sh("dd if=/dev/urandom of=/mnt/d/base bs=1M count=8 conv=fsync status=none && umount /mnt/d")
# at failover the source equals DR
sh("dd if=/dev/fvg/dr of=/dev/fvg/src bs=4M status=none")
sh(f"insmod {REPO}/bf/kvmdr-bf.ko")

logging.basicConfig(level=logging.INFO, format="%(name)s %(levelname)s %(message)s")
spec = importlib.util.spec_from_file_location("agent", f"{AGENT}/cbt-agent-2.0-4.py")
A = importlib.util.module_from_spec(spec)
spec.loader.exec_module(A)
import lxc_cdp as L   # noqa: E402

SRC, DR = "/dev/fvg/src", "/dev/fvg/dr"
state = {"state": "failover", "direction": "reverse", "fo_protection": True, "ct_fresh": True}
pair = {
    "pair_name": "ctpair", "primary_vm": "ctsrc", "cg_name": "cg", "object_type": "ct",
    "primary_host": "localhost", "primary_ssh_user": "root",
    "secondary_host": "localhost", "secondary_ssh_user": "root",
    "interval_seconds": 2, "delta_dir": f"{T}/repo/cg/ctpair/ctsrc/deltas", "ct_ring_mb": 64,
    "primary_disks": [{"target_dev": "rootfs", "path": SRC, "included": True}],
    "secondary_disks": [{"target_dev": "rootfs", "path": DR, "size_bytes": 96 << 20}],
}
FO_ROWS, UPDATES = [], []
A.db_get_pair = lambda gcfg, name: dict(pair, **state)


def _upd(gcfg, name, **kw):
    UPDATES.append(kw)
    if 'ct_fresh' in kw:
        state['ct_fresh'] = kw['ct_fresh']


A.db_update_pair = _upd
A.create_alert = lambda *a, **k: None
A.hv_autodetect = lambda *a, **k: 'pve'
A.build_cfg_from_pair = lambda p, d: {"replication": {"delta_dir": p["delta_dir"]},
                                      "target": {"host": "localhost", "ssh_user": "root"}}
A._ct_fo_record = lambda gcfg, pn, did, ts, fo_dir: FO_ROWS.append(
    {"delta_id": did, "cycle_at": datetime.fromtimestamp(ts, timezone.utc), "fo_dir": str(fo_dir)})


class _Cur:
    def __init__(self): self.rows = []
    def __enter__(self): return self
    def __exit__(self, *a): pass
    def execute(self, sql, params=()):
        if 'ct_fo_points' in sql:
            self.rows = sorted([dict(r) for r in FO_ROWS if r['cycle_at'] > params[1]],
                               key=lambda r: (r['cycle_at'], r['delta_id']))
        elif 'secondary_host' in sql:
            self.rows = [{'pair_name': 'ctpair', 'primary_disks': pair['secondary_disks']}] \
                if state['state'] in ('failover', 'failback') else []
        else:
            self.rows = []
    def fetchall(self): return self.rows


class _Conn:
    def cursor(self): return _Cur()
    def commit(self): pass
    def close(self): pass


A.get_db = lambda gcfg=None: _Conn()

marks = {}


def dr_container():
    """The DR container running: writes, deletes; cc_base taken mid-way."""
    time.sleep(3)
    sh("mount /dev/fvg/dr /mnt/d")
    for i in range(3):
        sh(f"dd if=/dev/urandom of=/mnt/d/a{i} bs=1M count=6 conv=fsync status=none")
    time.sleep(3)
    # failback step 1: cc_base snapshot while the container keeps writing
    sh("sync; lvcreate -q -s -kn -n dr_fbbase fvg/dr && lvchange -q -ay -K fvg/dr_fbbase")
    marks['S'] = datetime.now(timezone.utc)
    sh("dd if=/dev/fvg/dr_fbbase of=/dev/fvg/src bs=4M status=none")   # compare-and-copy result
    for i in range(3):
        sh(f"dd if=/dev/urandom of=/mnt/d/b{i} bs=1M count=5 conv=fsync status=none")
    sh("rm -f /mnt/d/a1 /mnt/d/base && sync")
    sh("umount /mnt/d")            # DR container stopped
    time.sleep(8)                  # last cycles cut the unmount writes
    state['state'] = 'failback'    # loop leaves (stop acknowledged)


async def main():
    th = threading.Thread(target=dr_container)
    th.start()
    await A.ct_fo_loop(dict(pair, **state), None)
    th.join()

asyncio.run(main())

fo_st = [u['ct_status'].adapted if hasattr(u['ct_status'], 'adapted') else u['ct_status']
         for u in UPDATES if 'ct_status' in u]
first, last = fo_st[0]['fo'], fo_st[-1]['fo']
ok(first.get('attached') and first.get('cycles') == 0, "armed: filter attached and published before any write")
ok(state["ct_fresh"] is False and last.get("rereads") == 0, f"fresh attach: no full re-read of the DR volume (rereads={last.get('rereads')}, fresh={state['ct_fresh']})")
ok((last.get('loop_stopped') or {}).get('state') == 'failback', "stop acknowledged on state failback")
ok(len(FO_ROWS) >= 2, f"FO deltas recorded ({len(FO_ROWS)})")

# reconcile while still failback: the DR filter is kept
log_r = logging.getLogger("reconcile")
kept = asyncio.run(A._ct_reconcile_once(None, log_r)) == [] and L.kbf_find(DR) is not None
ok(kept, "reconcile keeps the DR FO filter during failover/failback")

# failback step: apply FO deltas after cc_base - 120 s onto the source
from datetime import timedelta  # noqa: E402
after = (marks['S'] - timedelta(seconds=120)).isoformat()
r = asyncio.run(A.ct_fo_apply(pair, None, {'rootfs': SRC}, after, 1))
print("applied", r, flush=True)
bad = 0
with L.DirectReader(SRC) as a, L.DirectReader(DR) as b:
    off, size = 0, a.size
    while off < size:
        x, y = a.pread(1 << 20, off), b.pread(1 << 20, off)
        if x != y:
            bad += 1
            d4 = [off + i for i in range(0, 1 << 20, 4096) if x[i:i + 4096] != y[i:i + 4096]]
            print("differ at", [hex(o) for o in d4[:8]], len(d4), flush=True)
        off += 1 << 20
ok(bad == 0 and r['applied'] == len(FO_ROWS), f"source == DR after failback ({bad} MiB differ)")
sh("mount -o ro /dev/fvg/src /mnt/d")
files = sorted(os.listdir('/mnt/d'))
ok('base' not in files and 'a1' not in files and 'b2' in files and 'a0' in files,
   f"source filesystem has DR's last state ({files})")
sh("umount /mnt/d")

# detach before failback writes / after: helper detaches the DR node
det = A._ct_detach_paths([DR])
ok(len(det) == 1 and L.kbf_find(DR) is None, "detach helper removes the filter")

# a missing FO delta fails loudly
FO_ROWS.append({'delta_id': 'gone', 'cycle_at': datetime.now(timezone.utc), 'fo_dir': f"{T}/nowhere"})
try:
    asyncio.run(A.ct_fo_apply(pair, None, {'rootfs': SRC}, after, 2))
    loud = False
except RuntimeError as e:
    loud = 'missing' in str(e)
ok(loud, "missing FO delta → failback refuses")

sh("rmmod kvmdr-bf", check=False)
sh("vgchange -an fvg >/dev/null", check=False)
sh(f"losetup -d {loop}", check=False)
print("CT FO", "PASS" if ok_all else "FAIL", flush=True)
