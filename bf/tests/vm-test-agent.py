#!/usr/bin/env python3
"""Agent integration test for containers, inside a throwaway VM.

Runs the REAL agent ct_cdp_loop and the REAL apply_blocks_multi (local
qemu-nbd/qemu-io branch) against a mounted ext4 on an LVM-thin LV, with a
4 MiB ring so overflows force streamed re-reads, plus an online lvextend.
Only the database calls and ssh-to-self are stubbed. At the end the source
is frozen, the loop catches up, and source and DR LV must be byte-identical.
"""
import asyncio
import importlib.util
import logging
import os
import subprocess
import sys
import threading
import time

os.environ["KVMDR_LXC"] = "1"
os.environ["KVMDR_LXC_RING_MB"] = "4"
AGENT = os.environ.get("AGENT_DIR", "/home/claude/agent")
REPO = "/home/claude/io-filter-driver-for-linux"
T = "/tmp/kbfa"
sys.path.insert(0, AGENT)


def sh(cmd, check=True):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if check and r.returncode:
        raise SystemExit(f"FAILED: {cmd}\n{r.stdout}{r.stderr}")
    return r.stdout.strip()


sh(f"rm -rf {T}; mkdir -p {T}")
sh("modprobe dm-thin-pool")
sh(f"truncate -s 700M {T}/pv.img")
loop = sh(f"losetup -f --show {T}/pv.img")
sh(f"pvcreate -q {loop} && vgcreate -q avg {loop}")
sh("lvcreate -q -L 600M -T avg/pool")
sh("lvcreate -q -V 128M -T avg/pool -n src && lvcreate -q -V 128M -T avg/pool -n dr")
sh("mkfs.ext4 -q /dev/avg/src && mkdir -p /mnt/a && mount /dev/avg/src /mnt/a")
sh("dd if=/dev/urandom of=/mnt/a/before bs=1M count=10 conv=fsync status=none")
sh(f"insmod {REPO}/bf/kvmdr-bf.ko")

# ── sshd on 127.0.0.2: the DR "host", so apply takes the production
#    remote batch path (ssh + tar + qemu-nbd + qemu-io), not the local one ──
DRHOST = "127.0.0.2"
sh("mkdir -p /run/sshd /root/.ssh && chmod 700 /root/.ssh")
sh(f"ssh-keygen -q -t ed25519 -N '' -f {T}/hostkey")
sh(f"ssh-keygen -q -t ed25519 -N '' -f {T}/clientkey")
sh(f"cp {T}/clientkey.pub {T}/authorized_keys")
open(f"{T}/sshd_config", "w").write(
    f"ListenAddress {DRHOST}\nHostKey {T}/hostkey\nPermitRootLogin yes\n"
    f"AuthorizedKeysFile {T}/authorized_keys\nStrictModes no\nUsePAM yes\n"
    f"PidFile {T}/sshd.pid\nPasswordAuthentication no\n"
    f"Subsystem sftp /usr/lib/openssh/sftp-server\n")
sh(f"/usr/sbin/sshd -f {T}/sshd_config")
with open("/root/.ssh/config", "a") as f:
    f.write(f"\n# kvmdr-vm-test\nHost {DRHOST}\n  IdentityFile {T}/clientkey\n"
            f"  UserKnownHostsFile /dev/null\n")
print("sshd", sh(f"ssh -o StrictHostKeyChecking=no -o BatchMode=yes root@{DRHOST} echo DR_OK"))

logging.basicConfig(level=logging.INFO, format="%(name)s %(levelname)s %(message)s")
spec = importlib.util.spec_from_file_location("agent", f"{AGENT}/cbt-agent-2.0-4.py")
A = importlib.util.module_from_spec(spec)
spec.loader.exec_module(A)
import lxc_cdp as L   # noqa: E402

SRC, DR = "/dev/avg/src", "/dev/avg/dr"

# ── "initial sync": attach first, copy, put the copy on the DR LV ─────────
node = L.kbf_attach(SRC, 4)
print("attached", node)
size = L.DirectReader(SRC).size
ch = 4 << 20
open(f"{T}/base.raw", "wb").truncate(size)
A._ct_copy_batch(SRC, f"{T}/base.raw", [(i, i * ch, min(ch, size - i * ch))
                                       for i in range((size + ch - 1) // ch)])
sh(f"dd if={T}/base.raw of={DR} bs=4M oflag=direct status=none")
print("base copied")

state = {"state": "replicating"}
pair = {
    "pair_name": "ctpair", "primary_vm": "ctsrc", "cg_name": "cg",
    "primary_host": "localhost", "primary_ssh_user": "root",
    "secondary_host": DRHOST, "secondary_ssh_user": "root",
    "primary_disk_path": SRC, "primary_disk_node": None, "primary_bitmap": None,
    "primary_nbd_socket": None, "primary_nbd_export_id": None,
    "secondary_disk_path": DR, "secondary_nbd_socket": None,
    "interval_seconds": 2, "delta_dir": f"{T}/repo/cg/ctpair/ctsrc/deltas",
    "direction": "forward", "object_type": "ct", "ct_ring_mb": 4,
    "primary_disks": [{"target_dev": "rootfs", "path": SRC, "size_bytes": size,
                       "included": True, "is_os": True}],
    "secondary_disks": [{"target_dev": "rootfs", "path": DR, "size_bytes": size}],
}
updates = []
A.db_get_pair = lambda gcfg, name: dict(pair, **state)
A.db_update_pair = lambda gcfg, name, **kw: updates.append(kw)
A.create_alert = lambda *a, **k: None
# The test VM is not a PVE host, so hv_autodetect would say oVirt and the DR
# side would serve the raw LV as qcow2. Container pairs only exist on PVE.
A.hv_autodetect = lambda *a, **k: 'pve'
points = []
A._ct_point_record = lambda gcfg, pn, did, ts, cons: points.append((did, ts, cons))


# Record every cut: an empty cut (None) taken after the freeze means every
# write before the freeze was already cut and applied (cycles are sequential).
cuts = []
_orig_cut = L.Coalescer.cut


def _cut(self, *a, **k):
    r = _orig_cut(self, *a, **k)
    cuts.append((time.time(), r is None))
    return r


L.Coalescer.cut = _cut


def workload():
    time.sleep(3)
    for i in range(4):
        sh(f"dd if=/dev/urandom of=/mnt/a/f{i} bs=1M count=12 conv=fsync status=none")
        if i == 1:
            # DR snapshot mid-run, NOT between cycles on purpose: the converge
            # replay from before it must still land exactly on the last point
            sh("lvcreate -q -s -kn -n dr_snap_mid avg/dr")
    print("growing source 128M -> 192M")
    sh("lvextend -q -L 192M avg/src && resize2fs /dev/avg/src >/dev/null 2>&1")
    sh("dd if=/dev/urandom of=/mnt/a/big bs=1M count=40 conv=fsync status=none")
    sh("rm -f /mnt/a/before && sync")
    sh("fsfreeze -f /mnt/a")
    frozen = time.time()
    print("source frozen; letting the loop catch up")
    t_end = frozen + 900
    while time.time() < t_end and not any(t > frozen + 1 and empty for t, empty in cuts):
        time.sleep(1)
    print(f"caught up after {time.time() - frozen:.0f}s" if time.time() < t_end
          else "TIMEOUT waiting for catch-up")
    state["state"] = "idle"


async def main():
    th = threading.Thread(target=workload)
    th.start()
    await A.ct_cdp_loop(pair, None)
    th.join()


try:
    asyncio.run(main())
except Exception:
    # debug: show what the target was asked to write and qemu-io's own error
    print(sh("for d in /tmp/kvmdr_batch_*/; do echo == $d; cat $d/mani; ls -l $d; tail -5 $d/out; done", check=False))
    print(sh("ls -l /tmp/*.sock /run/*.sock 2>/dev/null; cat /tmp/cbt-qemu-nbd.log; ps aux | grep [q]emu-nbd", check=False))
    print(sh("d=$(ls -d /tmp/kvmdr_batch_*/ | head -1); f=$(head -1 $d/mani | cut -d'|' -f1); "
             "s=$(ps aux | grep [q]emu-nbd | grep -o 'socket=[^ ]*' | head -1 | cut -d= -f2); "
             "qemu-io -f raw -c \"write -s $d/$f 0 262144\" \"nbd+unix:///?socket=$s\"", check=False))
    raise

# ── compare source and DR (both read with O_DIRECT) ───────────────────────
ssz, dsz = L.DirectReader(SRC).size, L.DirectReader(DR).size
print(f"sizes: source {ssz >> 20} MiB, DR {dsz >> 20} MiB")
bad = 0
with L.DirectReader(SRC) as a, L.DirectReader(DR) as b:
    off = 0
    while off < ssz:
        if a.pread(1 << 20, off) != b.pread(1 << 20, off):
            bad += 1
        off += 1 << 20
st = L.cdp_status(os.open(node, os.O_RDONLY))
print(f"kernel: overflows={st['overflows']} records={st['records']}")
nd = len([d for d in os.listdir(pair["delta_dir"])])
print(f"deltas written: {nd}")
# ── status published for the UI (buffer use, filter state, catch-ups) ────
pub = [u['ct_status'].adapted if hasattr(u['ct_status'], 'adapted') else u['ct_status']
       for u in updates if 'ct_status' in u]
last = pub[-1] if pub else {}
v0 = (last.get('volumes') or [{}])[0]
# ring_mb is the pair setting clamped to the 16 MB floor; the filter itself was
# attached with 4 MB here to force overflows. Every cycle in this run is a
# catch-up (overflow), so there is no consistent point: last_cycle_at only.
st_ok = (bool(pub) and last.get('ring_mb') == 16 and v0.get('attached') and v0.get('ring_size') == 4 << 20
         and last.get('rereads', 0) >= 1 and last.get('last_cycle_at'))
print(f"ct_status: {len(pub)} update(s), ring_mb={last.get('ring_mb')}, "
      f"ring_size={v0.get('ring_size')}, rereads={last.get('rereads')}, "
      f"last_cycle_at={'set' if last.get('last_cycle_at') else 'missing'}")

# ── reconcile: a live pair keeps its filter, no pair → detached ───────────
class _Cur:
    def __init__(self, rows): self.rows = rows
    def __enter__(self): return self
    def __exit__(self, *a): pass
    def execute(self, *a): pass
    def fetchall(self): return self.rows
class _Conn:
    def __init__(self, rows): self.rows = rows
    def cursor(self): return _Cur(self.rows)
    def close(self): pass
log_r = logging.getLogger("reconcile")
A.get_db = lambda gcfg: _Conn([{'pair_name': 'ctpair', 'primary_disks': pair['primary_disks']}])
kept = asyncio.run(A._ct_reconcile_once(None, log_r)) == [] and L.kbf_find(SRC) == node
A.get_db = lambda gcfg: _Conn([])
gone = asyncio.run(A._ct_reconcile_once(None, log_r)) == [node] and L.kbf_find(SRC) is None
def _boom(gcfg): raise RuntimeError("db down")
A.get_db = _boom
safe = asyncio.run(A._ct_reconcile_once(None, log_r)) == []
print(f"reconcile: live pair kept={kept}, no pair detached={gone}, db error detaches nothing={safe}")

# ── container simulate data path: thin snapshot of the mid-run snapshot,
#    grown to the DR size (the source grew after it), then every delta
#    replayed onto it by the real sim_converge_volumes → must equal DR ────
from datetime import datetime as _dt, timezone as _tz   # noqa: E402
rows = [{'delta_id': d, 'created_at': _dt.fromtimestamp(ts, _tz.utc), 'bytes_total': 0}
        for d, ts, _c in points]


class _DCur(_Cur):
    def execute(self, sql, params=()):
        lo, hi = (_dt.fromisoformat(params[1]), _dt.fromisoformat(params[2]))
        self.rows = [r for r in rows if lo < r['created_at'] <= hi]


class _DConn(_Conn):
    def cursor(self): return _DCur([])


A.get_db = lambda gcfg: _DConn([])
sh(f"lvcreate -q -s -kn -n sim1 avg/dr_snap_mid && lvchange -ay avg/sim1 && "
   f"lvextend -q -L {dsz}b avg/sim1")
after = (rows[0]['created_at'].replace(year=2000)).isoformat()
upto = rows[-1]['created_at'].isoformat()
cv = asyncio.run(A.sim_converge_volumes(pair, None, {'rootfs': '/dev/avg/sim1'}, after, upto, 1))
sbad = 0
with L.DirectReader('/dev/avg/sim1') as a, L.DirectReader(DR) as b:
    off = 0
    while off < dsz:
        if a.pread(1 << 20, off) != b.pread(1 << 20, off):
            sbad += 1
        off += 1 << 20
sim_ok = sbad == 0 and cv['applied'] == len(rows) and not cv['skipped']
print(f"ct simulate converge: applied={cv['applied']} skipped={cv['skipped']}, "
      f"sim vs DR {'identical' if sbad == 0 else f'{sbad} MiB differ'}")
lk = A._pair_snap_lock("ctpair")
pts_ok = len(points) == nd and all(p[0] for p in points) and not lk.locked()
print(f"recovery points: {len(points)} recorded for {nd} delta(s), "
      f"consistent={sum(1 for p in points if p[2])}, snap lock free={not lk.locked()}")
ack = (last.get('loop_stopped') or {}).get('state') == 'idle'
print(f"stop acknowledged: {last.get('loop_stopped')}")
ok_all = bad == 0 and ssz == dsz and st_ok and kept and gone and safe and pts_ok and sim_ok and ack
print("AGENT COMPARE", "PASS" if bad == 0 and ssz == dsz else f"FAIL ({bad} MiB differ)")
print("AGENT CT ALL", "PASS" if ok_all else "FAIL")
sh("fsfreeze -u /mnt/a", check=False)
if L.kbf_find(SRC):
    L.kbf_detach(node)
sh("umount /mnt/a", check=False)
sh("rmmod kvmdr-bf", check=False)
sh(f"kill $(cat {T}/sshd.pid)", check=False)
cfg = open("/root/.ssh/config").read()
open("/root/.ssh/config", "w").write(cfg.split("\n# kvmdr-vm-test\n")[0])
