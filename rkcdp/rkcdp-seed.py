#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""
rkcdp-seed - seed this node's replica from its own VM disk, copied by the host.

Runs on the manager itself (pairing stage seed_mgr_replica, or by hand):
  1. find which Proxmox host runs this VM (match our SMBIOS uuid across
     /opt/kvmdr/hypervisors.json hosts) and the VM's disk
  2. on that host: chunked dd of the disk -> <journal>/<node>/replica.raw
     (64 MiB chunks, sparse, in place; the VM keeps running). Resumable:
     seed.json remembers the last finished chunk, a retry continues from it
  3. create an empty sparse seed.raw beside it and record the seed point;
     from then on rkcdpd saves each chunk's seed-time content into seed.raw
     the first time that chunk changes (copy-on-first-write)
  4. write manifest.seeded = {boot_id, time}; rkcdpd sees it, drains the
     changes made during the copy from the kernel bitmap, and reports CDP

The bitmap is cleared and the ring emptied just before the copy starts (with /
frozen, so no write is in flight), so the journal starts at the copy: the drain
covers only what changed while it ran, and no write from before it is
journaled. On 12 Oct tgt11, up for days, drained ~30% of its disk (every block
written since boot), and a later seed journaled 555 MB of ring backlog - every
write since rkcdpd last stopped - though the copy already had all of it.

Progress goes to <node>/seed.json (phase, percent, bytes, rate).

  rkcdp-seed [--journal DIR] [--host IP] [--vmid N]   (both auto-detected)
  rkcdp-seed --status                                  print seed.json
"""
import argparse
import fcntl
import json
import os
import re
import socket
import subprocess
import sys
import time

CONF = "/etc/rkcdp/rkcdp.conf"
HOSTS_FILE = "/opt/kvmdr/hypervisors.json"
SSH = ["ssh", "-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8"]


def log(msg):
    sys.stderr.write("rkcdp-seed: %s\n" % msg)
    sys.stderr.flush()


def ssh(host, cmd, timeout=60):
    return subprocess.run(SSH + ["root@%s" % host, cmd], capture_output=True, text=True, timeout=timeout)


def write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1)
    os.replace(tmp, path)


def load_json(path, default=None):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


def boot_id():
    with open("/proc/sys/kernel/random/boot_id") as f:
        return f.read().strip()


def my_uuid():
    """This VM's SMBIOS UUID: Proxmox sets it per VM (smbios1: uuid=...), so it
    is unique even when a rebuilt VM reuses the old VM's MAC."""
    try:
        with open("/sys/class/dmi/id/product_uuid") as f:
            return f.read().strip().lower()
    except OSError:
        return ""


def find_vm(hosts, uuid):
    """Return (host_ip, vmid) of the one VM whose smbios1 uuid is ours.
    Matching by MAC picked a stale VM on 4 Oct 2026 (old VM 100 and rebuilt
    VM 9100 shared tgt11's MAC), so the seed copied the wrong disk."""
    if not re.fullmatch(r"[0-9a-f-]{36}", uuid or ""):
        raise RuntimeError("cannot read a valid /sys/class/dmi/id/product_uuid: %r" % uuid)
    # judge by output only: grep's exit code is 1 whenever a file does not match
    script = "grep -liE '^smbios1:.*uuid=%s' /etc/pve/qemu-server/*.conf 2>/dev/null; true" % uuid
    found = []
    for h in hosts:
        ip = h.get("ip") or h.get("hostname")
        if not ip:
            continue
        r = ssh(ip, script, timeout=30)
        for m in re.finditer(r"/(\d+)\.conf", r.stdout or ""):
            found.append((ip, int(m.group(1))))
    if len(found) > 1:
        raise RuntimeError("SMBIOS uuid %s matches more than one VM: %s" % (uuid, found))
    return found[0] if found else (None, None)


def cdp_char_dev(dm_name):
    """/dev/cdpN of the dm-cdp target wrapping this node's disk."""
    r = subprocess.run(["dmsetup", "status", dm_name], capture_output=True, text=True)
    f = r.stdout.split()
    if r.returncode != 0 or len(f) < 4 or f[2] != "cdp":
        raise RuntimeError("dm %s is not a cdp target: the root disk is not wrapped yet "
                           "(rkcdp-setup, then reboot)" % dm_name)
    return "/dev/" + f[3]


def clear_bitmap_quiesced(freeze, clear, thaw):
    """Clear the dirty bitmap and empty the ring with nothing in flight.
    dm-cdp marks a chunk when a write is SUBMITTED; clearing while one is in
    flight would drop its mark though its data may not be on disk yet for the
    copy to read. A frozen filesystem has no writes in flight, so every record
    in the ring is complete and older than the copy, and every write after the
    thaw is marked and recorded after the clear."""
    freeze()
    try:
        clear()
    finally:
        thaw()


def empty_ring(read):
    """Read and discard the ring until it is empty. Returns bytes discarded."""
    n = 0
    while True:
        try:
            b = read()
        except BlockingIOError:
            break
        if not b:
            break
        n += len(b)
    return n


def reset_bitmap(dm_name):
    dev = cdp_char_dev(dm_name)

    def freeze():
        r = subprocess.run(["fsfreeze", "-f", "/"], capture_output=True, text=True, timeout=30)
        if r.returncode != 0:
            raise RuntimeError("fsfreeze -f / failed: %s" % r.stderr.strip())

    def clear():
        fd = os.open(dev, os.O_RDONLY | os.O_NONBLOCK)
        try:
            fcntl.ioctl(fd, 0xCD03)             # DM_CDP_IOC_BITMAP_CLEAR
            n = empty_ring(lambda: os.read(fd, 16 << 20))
            if n:
                log("discarded %d MiB of ring backlog written before the copy" % (n >> 20))
        finally:
            os.close(fd)

    def thaw():
        subprocess.run(["fsfreeze", "-u", "/"], capture_output=True, timeout=30)

    clear_bitmap_quiesced(freeze, clear, thaw)


def disk_size(host, path):
    r = ssh(host, "blockdev --getsize64 %s 2>/dev/null || stat -c %%s %s" % (path, path))
    try:
        return int(r.stdout.split()[0])
    except (ValueError, IndexError):
        return 0


def vm_disk(host, vmid):
    r = ssh(host, "qm config %d | grep -E '^(scsi|virtio|sata)0:' | head -1" % vmid)
    m = re.search(r":\s*([^,\s]+)", r.stdout)
    if not m:
        raise SystemExit("cannot find boot disk of VM %d on %s: %s" % (vmid, host, r.stdout.strip() or r.stderr.strip()))
    vol = m.group(1)
    r = ssh(host, "pvesm path %s" % vol)
    path = r.stdout.strip()
    if r.returncode != 0 or not path:
        raise SystemExit("pvesm path %s failed on %s: %s" % (vol, host, r.stderr.strip()))
    return vol, path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--journal")
    ap.add_argument("--host")
    ap.add_argument("--vmid", type=int)
    ap.add_argument("--status", action="store_true")
    a = ap.parse_args()

    conf = {"journal": "/replication/_kvmdr/rkcdp", "node": socket.gethostname(), "dm_name": "rkcdp"}
    conf.update(load_json(CONF, {}) or {})
    journal = a.journal or conf["journal"]
    node = conf.get("node") or socket.gethostname()
    nd = os.path.join(journal, node)
    os.makedirs(nd, exist_ok=True)
    seed_json = os.path.join(nd, "seed.json")

    if a.status:
        print(json.dumps(load_json(seed_json, {"phase": "none"}), indent=1))
        return 0

    resume = dict((load_json(seed_json, {}) or {}).get("resume") or {})

    def progress(phase, pct=None, msg="", **kw):
        d = {"phase": phase, "percent": pct, "msg": msg, "time": time.time(), "node": node}
        d.update(kw)
        if "chunk" in kw:
            resume.update(host=kw.get("host"), vmid=kw.get("vmid"), total=kw.get("total"), chunk=kw["chunk"])
        if phase == "done":
            resume.clear()
        d["resume"] = dict(resume)
        write_json(seed_json, d)
        log("%s %s%s" % (phase, ("%d%% " % pct) if pct is not None else "", msg))

    try:
        # 1. locate the VM
        progress("locate", None, "finding this VM on its host")
        host, vmid = a.host, a.vmid
        if not (host and vmid):
            hosts = load_json(HOSTS_FILE, []) or []
            if a.host:
                hosts = [{"ip": a.host}]
            host, vmid = find_vm(hosts, my_uuid())
        if not host or not vmid:
            raise RuntimeError("could not find a VM with this node's SMBIOS uuid on any host in %s" % HOSTS_FILE)
        vol, disk = vm_disk(host, vmid)
        total = disk_size(host, disk)
        r = ssh(host, "test -d %s && echo ok" % journal)
        if "ok" not in r.stdout:
            raise RuntimeError("host %s cannot see %s (replication share not mounted there)" % (host, journal))
        progress("locate", 0, "VM %d on %s, disk %s" % (vmid, host, vol), host=host, vmid=vmid, disk=disk)

        if os.path.exists(os.path.join(nd, "base.raw")):
            raise RuntimeError("%s already holds a journal (base.raw): release it on the storage "
                               "host and remove the directory before seeding again" % nd)

        # 2. replica.raw on the host, in place, chunked and resumable:
        #    64 MiB chunks, one ssh session; the host prints each finished
        #    chunk index, seed.json keeps it, a retry resumes from there.
        replica = os.path.join(nd, "replica.raw")
        if not os.path.exists(replica):
            with open(replica, "wb") as f:
                f.truncate(total)
        CH = 64 << 20
        nchunks = (total + CH - 1) // CH
        start = 0
        # resume only within the same boot: a reboot reset the bitmap, so writes
        # to chunks copied before it are no longer tracked - copy again
        if resume.get("host") == host and resume.get("vmid") == vmid and resume.get("total") == total \
                and isinstance(resume.get("chunk"), int) and resume.get("boot_id") == boot_id():
            start = resume["chunk"] + 1
            log("resuming copy at chunk %d/%d" % (start, nchunks))
        else:
            reset_bitmap(conf["dm_name"])
            resume.clear()
            resume["boot_id"] = boot_id()
            log("dirty bitmap cleared: the drain will cover only writes made during the copy")
        script = ("for i in $(seq %d %d); do "
                  "dd if=%s of=%s bs=%d skip=$i seek=$i count=1 conv=notrunc,sparse iflag=fullblock status=none || exit 1; "
                  "echo $i; done" % (start, nchunks - 1, disk, replica, CH))
        cmd = SSH + ["root@%s" % host, script]
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
        t0 = time.time()
        samples = []
        last_pct = -1
        last_w = 0
        for line in p.stdout:
            line = line.strip()
            if not line.isdigit():
                continue
            i = int(line)
            done_b = min(total, (i + 1) * CH)
            frac = done_b / total
            pct = int(frac * 100)
            now = time.time()
            samples.append((now, done_b))
            samples = [x for x in samples if now - x[0] <= 60] or samples[-1:]
            rate = 0.0
            if len(samples) >= 2 and samples[-1][0] > samples[0][0]:
                rate = (samples[-1][1] - samples[0][1]) / (samples[-1][0] - samples[0][0])
            eta = int((total - done_b) / rate) if rate > 0 else None
            if pct != last_pct or now - last_w > 5:
                progress("copy", pct, "copying disk on %s" % host, host=host, vmid=vmid,
                         chunk=i, done=done_b, total=total, mbps=round(rate / 1048576, 1), eta_sec=eta)
                last_pct, last_w = pct, now
        rc = p.wait()
        if rc != 0:
            raise RuntimeError("copy failed on %s (rc=%s): %s" % (host, rc, (p.stderr.read() or "")[-200:].strip()))
        progress("copy", 100, "replica.raw written", host=host, vmid=vmid)

        # 3. seed point: empty sparse seed.raw; rkcdpd fills it copy-on-first-write
        seed = os.path.join(nd, "seed.raw")
        if not os.path.exists(seed):
            with open(seed, "wb") as f:
                f.truncate(total)

        # 4. tell rkcdpd
        mp = os.path.join(nd, "manifest.json")
        m = load_json(mp, {}) or {}
        now = time.time()
        m["seeded"] = {"boot_id": boot_id(), "time": now, "host": host, "vmid": vmid, "disk": vol}
        m["seed_point"] = {"time": now, "boot_id": boot_id()}
        m["size"] = total
        write_json(mp, m)
        progress("drain", None, "waiting for rkcdpd to drain changes made during the copy")

        # 5. wait for CDP; no cap — a live daemon is progress, only a dead
        #    one (no status update for 5 min) or a failure state ends this
        st_path = os.path.join(nd, "status.json")
        last_pct, last_log = None, 0.0
        t_seed = time.time()
        seen_live = False
        while True:
            st = load_json(st_path, {}) or {}
            # only a status written after the seed counts: a leftover one from
            # an earlier run could say CDP (false "protected") or be old (false
            # "rkcdpd died")
            fresh = float(st.get("time") or 0) > t_seed
            age = time.time() - float(st.get("time") or 0)
            state = st.get("state") if fresh else None
            if fresh:
                seen_live = True
            if state == "CDP":
                progress("done", 100, "protected")
                return 0
            if seen_live and age > 300:
                raise RuntimeError("rkcdpd stopped updating status (%d s ago)" % age)
            if not fresh or age > 10:
                if time.time() - last_log >= 30:
                    progress("drain", None, "rkcdpd is not running - start it: systemctl enable --now rkcdpd")
                    last_log = time.time()
            elif state not in ("WAITING", None):   # RECOVERING / RESYNC is the drain itself
                done, tot = st.get("recovery_done"), st.get("recovery_total")
                pct = int(done * 100 / tot) if done is not None and tot else None
                if pct != last_pct or time.time() - last_log >= 30:
                    progress("drain", pct, "rkcdpd %s%s" % (state.lower(), " %d%%" % pct if pct is not None else ""))
                    last_pct, last_log = pct, time.time()
            time.sleep(2)
    except Exception as e:
        progress("failed", None, str(e))
        log("FAILED: %s" % e)
        return 1


if __name__ == "__main__":
    sys.exit(main())
