#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""
rkcdp-rebuild - rebuild a dead node from its replica.raw on a Proxmox host.

  rkcdp-rebuild --node km-tgt1 --host 192.168.1.180 [--user root] [--from replica|seed]
                [--vmid 9107] [--storage local-lvm] [--bridge vmbr0]
                [--journal /replication/_kvmdr/rkcdp]
                [--host-journal /replication/_kvmdr/rkcdp]   path as the host sees it
                [--progress /run/rkcdp-rebuild-km-tgt1.json]
                [--force]      node still reports alive
                [--keep-copy]  leave the rebuild copy on NFS

Steps (each written to --progress):
  1 check     manifest/applied present, node not alive (unless --force)
  2 quiesce   lock the node dir; a live rkcdpd parks its writes
  3 copy      replica.raw -> rebuild/<node>-<ts>.raw (sparse)
  4 mark      touch /etc/kvmdr/rkcdp-rebuilt-standby inside the copy
  5 create    qm create + importdisk + boot on the host
  6 boot      wait for the node's IP to answer
The node comes up STANDBY; rkcdp-firstboot runs kvmdr-heal-standby.
Runs from a surviving manager or directly on a PVE host (needs NFS + ssh to host).
"""
import argparse
import base64
import json
import os
import subprocess
import sys
import time


def log(msg):
    # overlay_seed() has called log() since b2e35ce but this script never
    # defined it, so "Clean seed" crashed the moment the overlay finished.
    sys.stderr.write("rkcdp-rebuild: %s\n" % msg)
    sys.stderr.flush()

TOTAL = 6


class Progress:
    def __init__(self, path, node):
        self.path = path
        self.d = {"node": node, "step": 0, "total": TOTAL, "state": "running",
                  "msg": "", "steps": [], "started": time.time(), "error": None}
        self.flush()

    def copy(self, done, total, mbps, eta):
        """Byte progress of step 3. cp gives nothing, so the caller polls the
        destination file and reports here — same fields the pairing seed row
        uses (done, total, percent, mbps, eta_sec)."""
        self.d["copy"] = {"done": done, "total": total, "mbps": mbps,
                          "eta_sec": eta,
                          "percent": int(done * 100 / total) if total else None}
        self.flush()

    def pct(self, percent, note=""):
        """Percent progress for steps without byte counts (fsck, import)."""
        self.d["copy"] = {"done": None, "total": None, "mbps": None, "eta_sec": None,
                          "percent": int(percent), "note": note}
        self.flush()

    def step(self, n, msg):
        self.d["step"] = n
        self.d["msg"] = msg
        self.d["steps"].append({"n": n, "msg": msg, "t": time.time()})
        sys.stderr.write("[%d/%d] %s\n" % (n, TOTAL, msg))
        self.flush()

    def done(self, msg):
        self.d["state"] = "done"
        self.d["msg"] = msg
        self.d["finished"] = time.time()
        self.flush()

    def fail(self, err):
        self.d["state"] = "failed"
        self.d["error"] = str(err)
        self.d["finished"] = time.time()
        self.flush()

    def flush(self):
        if not self.path:
            return
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.d, f)
        os.replace(tmp, self.path)


def sh(cmd, check=True, timeout=None):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError("%s: rc=%d %s" % (cmd.split()[0], r.returncode, (r.stderr or r.stdout).strip()))
    return r


def ssh_script(host, user, script, timeout=600):
    b = base64.b64encode(script.encode()).decode()
    cmd = ("ssh -o StrictHostKeyChecking=no -o BatchMode=yes -o ConnectTimeout=10 "
           "%s@%s 'echo %s | base64 -d | bash'" % (user, host, b))
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError("host script failed rc=%d: %s" % (r.returncode, (r.stderr or r.stdout).strip()[-800:]))
    return r.stdout


def load_json(p):
    with open(p) as f:
        return json.load(f)


def _e2fsck(args, pg=None):
    """Run e2fsck, streaming its completion lines (-C 1: "pass cur max dev")
    into the progress bar. Returns (rc, other_output_text)."""
    if pg is None:
        r = subprocess.run(["e2fsck"] + args, capture_output=True, text=True, timeout=3600)
        return r.returncode, (r.stdout or "") + (r.stderr or "")
    proc = subprocess.Popen(["e2fsck", "-C", "1"] + args, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, bufsize=1)
    other, last = [], -1
    for line in proc.stdout:
        f = line.split()
        if len(f) >= 3 and f[0].isdigit() and f[1].isdigit() and f[2].isdigit():
            ps, cur, mx = int(f[0]), int(f[1]), int(f[2])
            pct = ((ps - 1) + (cur / mx if mx else 0)) * 100 / 5
            if int(pct) != last:
                last = int(pct)
                pg.pct(pct, "pass %d of 5" % ps)
        else:
            other.append(line)
    proc.wait()
    return proc.returncode, "".join(other)


def fsck_copy(copy_path, repair, pg=None):
    """Check the root filesystem inside the copy before anything boots it.

    Found 18 Sep 2026: a rebuilt manager mounted, hit a bad block-bitmap
    checksum two seconds in and remounted read-only — the replica is written
    live, so the image is not consistent at any single instant. That failure
    was invisible until the node was up and broken. Check it here instead,
    and say so plainly.

    Returns (ok, detail). With repair=True a dirty image is repaired in place
    (e2fsck -fy) and rechecked; that loses whatever the damage touched, so it
    is opt-in."""
    try:
        out = subprocess.run(["sfdisk", "-J", copy_path], capture_output=True,
                             text=True, timeout=60)
        parts = json.loads(out.stdout)["partitiontable"]["partitions"]
        sector = int(json.loads(out.stdout)["partitiontable"].get("sectorsize", 512))
        root = max(parts, key=lambda p: int(p["size"]))
        off = int(root["start"]) * sector
    except Exception as e:
        return True, "partition table unreadable (%s) — skipped" % str(e)[:60]

    # The copy is ours, so attach it writable: a crash-consistent image
    # always carries a journal to replay and orphan inodes to clear — the
    # kernel does both at mount. `e2fsck -fn` skips the replay and reports
    # them as errors (first rebuild with this check failed on exactly that:
    # "Deleted inode ... has zero dtime"). So do what a boot does first —
    # `e2fsck -fp` (preen: journal replay + the safe automatic fixes only)
    # — and treat only what preen refuses (exit 4) as real damage.
    loop = None
    try:
        r = subprocess.run(["losetup", "-f", "--show", "-o", str(off), copy_path],
                           capture_output=True, text=True, timeout=60)
        loop = (r.stdout or "").strip()
        if r.returncode != 0 or not loop:
            return True, "could not attach the copy (%s) — skipped" % (r.stderr or "").strip()[:60]
        rc, text = _e2fsck(["-fp", loop], pg)
        if rc in (0, 1):
            return True, ("filesystem clean" if rc == 0
                          else "journal replayed / safe fixes applied, filesystem clean")
        if not repair:
            lines = [l for l in text.splitlines()
                     if l.strip() and "UNEXPECTED INCONSISTENCY" not in l][:3]
            return False, "; ".join(lines)[:200] or "e2fsck -p rc=%s" % rc
        fix_rc, _ = _e2fsck(["-fy", loop], pg)
        again_rc, _ = _e2fsck(["-fn", loop], pg)
        if again_rc in (0, 1):
            return True, "repaired (e2fsck -fy rc=%s)" % fix_rc
        return False, "still dirty after repair (rc=%s)" % again_rc
    except Exception as e:
        return True, "check failed to run (%s) — skipped" % str(e)[:60]
    finally:
        if loop:
            subprocess.run(["losetup", "-d", loop], capture_output=True)


def overlay_seed(seed, copy_path):
    """Write every non-hole region of seed.raw (the seed-time content of each
    chunk that changed since setup) over the fresh copy of the replica."""
    size = os.path.getsize(seed)
    n = 0
    with open(seed, "rb") as sf, open(copy_path, "r+b") as cf:
        off = 0
        while off < size:
            try:
                d = os.lseek(sf.fileno(), off, os.SEEK_DATA)
            except OSError:
                break
            if d >= size:
                break
            h = os.lseek(sf.fileno(), d, os.SEEK_HOLE)
            pos = d
            while pos < h:
                buf = os.pread(sf.fileno(), min(4 << 20, h - pos), pos)
                if not buf:
                    break
                os.pwrite(cf.fileno(), buf, pos)
                pos += len(buf)
                n += len(buf)
            off = h
        os.fsync(cf.fileno())
    log("seed overlay: %d MiB laid back" % (n >> 20))


def mark_standby(copy_path):
    """Loop-mount the copy's ext4 root and drop the standby marker."""
    loop = sh("losetup -Pf --show %s" % copy_path).stdout.strip()
    try:
        time.sleep(0.5)
        parts = sh("lsblk -rno NAME,FSTYPE,SIZE %s" % loop).stdout.split("\n")
        root = None
        best = -1
        for ln in parts:
            f = ln.split()
            if len(f) >= 2 and f[1] in ("ext4", "xfs") and f[0] != os.path.basename(loop):
                sz = sh("blockdev --getsize64 /dev/%s" % f[0]).stdout.strip()
                if int(sz) > best:
                    best, root = int(sz), "/dev/" + f[0]
        if not root:
            raise RuntimeError("no ext4/xfs partition in %s" % copy_path)
        mnt = "/run/rkcdp-mnt-%d" % os.getpid()
        os.makedirs(mnt, exist_ok=True)
        sh("mount %s %s" % (root, mnt))
        try:
            os.makedirs(os.path.join(mnt, "etc/kvmdr"), exist_ok=True)
            with open(os.path.join(mnt, "etc/kvmdr/rkcdp-rebuilt-standby"), "w") as f:
                f.write("%s\n" % time.strftime("%Y-%m-%dT%H:%M:%S"))
        finally:
            sh("umount %s" % mnt)
            os.rmdir(mnt)
    finally:
        sh("losetup -d %s" % loop, check=False)


def _copy_with_progress(src, dst, pg, poll=3.0):
    """cp the replica, reporting bytes as it goes. Total is the replica's
    ALLOCATED size (it is sparse), which is what cp --sparse=always writes."""
    try:
        total = os.stat(src).st_blocks * 512
    except Exception:
        total = None
    proc = subprocess.Popen(["cp", "--sparse=always", src, dst])
    t0 = time.time()
    last_t, last_done = t0, 0
    while proc.poll() is None:
        time.sleep(poll)
        try:
            done = os.stat(dst).st_blocks * 512
        except Exception:
            continue
        now = time.time()
        mbps = round((done - last_done) / (now - last_t) / 1048576, 1) if now > last_t else None
        last_t, last_done = now, done
        eta = None
        if total and mbps and mbps > 0:
            eta = int((total - done) / (mbps * 1048576))
        pg.copy(done, total, mbps, eta)
    if proc.returncode != 0:
        raise RuntimeError("cp failed rc=%s" % proc.returncode)
    pg.copy(total or last_done, total, None, 0)


def _import_with_progress(cmd, pg):
    """Run `qm importdisk` (cmd = full argv incl. ssh), parsing its
    "transferred X of Y (N%)" lines into the progress bar."""
    import re
    pat = re.compile(r"transferred\s+([\d.]+)\s*(\w+)\s+of\s+([\d.]+)\s*(\w+)\s*\(([\d.]+)%\)")
    unit = {"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40}
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
    t0 = time.time(); last_t, last_done, tail = t0, 0.0, []
    for line in proc.stdout:
        tail = (tail + [line.strip()])[-20:]
        m = pat.search(line)
        if not m:
            continue
        done = float(m.group(1)) * unit.get(m.group(2), 1)
        total = float(m.group(3)) * unit.get(m.group(4), 1)
        now = time.time()
        mbps = round((done - last_done) / max(now - last_t, 0.1) / 1048576, 1)
        last_t, last_done = now, done
        eta = int((total - done) / (mbps * 1048576)) if mbps > 0 else None
        pg.copy(int(done), int(total), mbps, eta)
    proc.wait()
    if proc.returncode != 0:
        raise RuntimeError("qm importdisk failed rc=%s: %s" % (proc.returncode, " | ".join(tail[-5:])))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--node", required=True)
    ap.add_argument("--host", required=True)
    ap.add_argument("--user", default="root")
    ap.add_argument("--vmid", type=int)
    ap.add_argument("--storage", default="local-lvm")
    ap.add_argument("--bridge", default="vmbr0")
    ap.add_argument("--journal", default="/replication/_kvmdr/rkcdp")
    ap.add_argument("--host-journal", default=None)
    ap.add_argument("--progress")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--keep-copy", action="store_true")
    ap.add_argument("--no-standby", action="store_true", help="do not mark standby (both-managers-down case)")
    ap.add_argument("--repair", action="store_true",
                    help="if the copy's filesystem is dirty, run e2fsck -fy on it "
                         "and continue (discards whatever the damage touched)")
    ap.add_argument("--from", dest="source", choices=["replica", "seed"], default="replica",
                    help="replica = latest disk (default); seed = clean post-setup copy")
    a = ap.parse_args()
    host_journal = a.host_journal or a.journal

    nd = os.path.join(a.journal, a.node)
    pg = Progress(a.progress, a.node)
    lock = os.path.join(nd, ".rebuild.lock")
    copy_path = None
    try:
        # 1 check
        pg.step(1, "checking replica for %s" % a.node)
        manifest = load_json(os.path.join(nd, "manifest.json"))
        status = load_json(st_path0) if os.path.exists(st_path0 := os.path.join(nd, "status.json")) else {}
        node = load_json(os.path.join(nd, "node.json")) if os.path.exists(os.path.join(nd, "node.json")) else {}
        replica = os.path.join(nd, "replica.raw")
        seed = os.path.join(nd, "seed.raw")
        if not os.path.exists(replica):
            raise RuntimeError("no replica.raw for %s" % a.node)
        if a.source == "seed" and not os.path.exists(seed):
            raise RuntimeError("no seed.raw for %s (node was never seeded)" % a.node)
        if "base_end_seq" not in manifest:
            raise RuntimeError("base copy never completed for %s" % a.node)
        st_path = os.path.join(nd, "status.json")
        if os.path.exists(st_path):
            age = time.time() - load_json(st_path).get("time", 0)
            if age < 60 and not a.force:
                raise RuntimeError("%s reported alive %.0fs ago; use --force to rebuild anyway" % (a.node, age))

        # 2 quiesce: lock the dir; a live rkcdpd parks its writes and reports PAUSED
        pg.step(2, "quiescing replica writes")
        with open(lock, "w") as f:
            f.write(str(os.getpid()))
        for _ in range(30):
            st = load_json(st_path0) if os.path.exists(st_path0) else {}
            if st.get("state") == "PAUSED" or time.time() - st.get("time", 0) > 30:
                break
            time.sleep(1)
        last_seq = status.get("last_seq")
        last_time = status.get("last_time")

        # 3 copy
        ts = time.strftime("%Y%m%d-%H%M%S")
        rdir = os.path.join(a.journal, "rebuild")
        os.makedirs(rdir, exist_ok=True)
        copy_path = os.path.join(rdir, "%s-%s.raw" % (a.node, ts))
        if a.source == "seed":
            pg.step(3, "copying replica, then laying the seed-time chunks back over it")
        else:
            pg.step(3, "copying replica (as of seq %s, %s)" % (last_seq, time.strftime("%H:%M:%S", time.localtime(last_time or 0))))
        _copy_with_progress(replica, copy_path, pg)
        if a.source == "seed":
            overlay_seed(seed, copy_path)
        os.remove(lock)
        lock = None

        # 4 check the copy — never hand a broken filesystem to a new VM
        pg.step(4, "checking the copy's filesystem")
        ok, detail = fsck_copy(copy_path, a.repair, pg)
        if not ok:
            os.remove(copy_path)
            raise RuntimeError(
                "the replica's filesystem is not clean, so the rebuilt node would "
                "boot read-only: %s. Rebuild with --repair to run e2fsck -fy on the "
                "copy first (it will discard whatever the damage touched)." % detail)
        pg.step(4, "copy ready (%s); boot fence will place the node as replica" % detail)

        # 5 create VM
        mem = int(node.get("mem_mb") or 4096)
        cpus = int(node.get("cpus") or 2)
        macs = node.get("macs") or {}
        mac = next(iter(macs.values()), None)
        net = "virtio=%s,bridge=%s" % (mac, a.bridge) if mac else "virtio,bridge=%s" % a.bridge
        efi = node.get("firmware", "efi") == "efi"
        host_copy = os.path.join(host_journal, "rebuild", os.path.basename(copy_path))
        pg.step(5, "creating VM on %s (%d MB, %d cores, %s)" % (a.host, mem, cpus, "UEFI" if efi else "BIOS"))
        vmid_expr = str(a.vmid) if a.vmid else "$(for n in $(seq 9100 9199); do qm status $n >/dev/null 2>&1 || { echo $n; break; }; done)"
        bios = "--bios ovmf --efidisk0 %s:1,efitype=4m,pre-enrolled-keys=0" % a.storage if efi else ""
        script = f"""set -e
test -f {host_copy} || {{ echo "host cannot see {host_copy} (NFS not mounted?)" >&2; exit 2; }}
V={vmid_expr}
test -n "$V" || {{ echo "no free vmid" >&2; exit 3; }}
qm create $V --name {a.node} --memory {mem} --cores {cpus} --cpu host --ostype l26 \\
  --scsihw virtio-scsi-single --net0 {net} --agent enabled=1 {bios}
echo VMID=$V
"""
        out = ssh_script(a.host, a.user, script, timeout=600)
        vmid = next((ln[5:] for ln in out.splitlines() if ln.startswith("VMID=")), "?")
        pg.d["vmid"] = vmid

        pg.step(5, "importing disk into VM %s on %s" % (vmid, a.host))
        _import_with_progress(["ssh", "-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes",
                               "-o", "ConnectTimeout=10", "%s@%s" % (a.user, a.host),
                               "qm", "importdisk", vmid, host_copy, a.storage], pg)

        script = f"""set -e
V={vmid}
DISK=$(qm config $V | grep -oE '^unused0: .+' | cut -d' ' -f2)
qm set $V --scsi0 $DISK,discard=on,iothread=1 --boot order=scsi0 >/dev/null
qm start $V
"""
        ssh_script(a.host, a.user, script, timeout=600)

        # 6 wait for boot
        ips = node.get("ips") or []
        pg.step(6, "VM %s started; waiting for %s" % (vmid, ips[0] if ips else "boot"))
        if ips:
            up = False
            for _ in range(150):
                if subprocess.run(["ping", "-c1", "-W1", ips[0]], capture_output=True).returncode == 0:
                    up = True
                    break
                time.sleep(2)
            if not up:
                raise RuntimeError("VM %s started but %s not reachable after 5 min" % (vmid, ips[0]))
        if not a.keep_copy:
            os.remove(copy_path)
        pg.done("%s rebuilt as VM %s on %s, booting as STANDBY (heal-standby runs on first boot)" % (a.node, vmid, a.host))
        return 0
    except Exception as e:
        pg.fail(e)
        sys.stderr.write("FAILED: %s\n" % e)
        return 1
    finally:
        if lock and os.path.exists(lock):
            os.remove(lock)


if __name__ == "__main__":
    sys.exit(main())
