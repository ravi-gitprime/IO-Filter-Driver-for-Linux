#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""
rkcdp-rebuild - bring a dead node back from any recovery point, boot first.

  rkcdp-rebuild --node tgt11 --host 192.168.1.190 [--user root]
                [--seq N | --at EPOCH]            point (default: latest)
                [--vmid 9107] [--storage local-lvm] [--bridge vmbr0]
                [--journal /replication/_kvmdr/rkcdp]
                [--progress /run/rkcdp/rebuild-tgt11.json]
                [--force]                          node still reports alive

The same mechanism Proxmox uses for PBS live-restore, with our journal as
the source instead of a backup:

  1 check   the point exists; the node is silent; no VM with its MAC is
            running on the host (a live old VM + a rebuilt one = split brain)
  2 serve   this process exports the point read-only over NBD (rkpit) and
            holds a lease so retention cannot fold the base under it
  3 create  qm create with an EMPTY raw volume on --storage; the disk is
            attached as alloc-track(file=volume, backing=nbd point): reads of
            blocks not yet copied come from the point, writes land locally
  4 boot    the VM starts at once; wait for its IP
  5 stream  QEMU block-stream copies the rest in the background (live %);
            alloc-track removes itself when done (auto-remove=on), the NBD
            node is deleted and the VM config is rewritten to a plain scsi0

Nothing is copied before boot and the journal is never written, so a
failed rebuild can simply be retried, at the same point or another.
The node boots as itself; kvmdr-db-fence reads the witness and rejoins
it as a replica of the live primary (no marker needed).

This process must stay up until step 5 ends: it IS the NBD server. If it
dies mid-stream the VM loses its source, so it is stopped (as Proxmox does
for a failed live-restore) and the rebuild is retried.
"""
import argparse
import base64
import json
import os
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rkjournal as J  # noqa: E402
import rkpit  # noqa: E402
import rkseed as K  # noqa: E402

TOTAL = 5


def log(msg):
    sys.stderr.write("rkcdp-rebuild: %s\n" % msg)
    sys.stderr.flush()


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


def _errors(text):
    """The useful lines of a host's output: perl's locale warnings (the ssh
    session forwards LC_CTYPE=UTF-8) are dropped, every other line is kept."""
    keep, skipping = [], False
    for ln in (text or "").splitlines():
        if ln.startswith("perl: warning:"):
            skipping = "Please check" in ln
            continue
        if skipping and (ln.startswith("\t") or ln.startswith("    are supported")):
            continue
        skipping = False
        if ln.strip():
            keep.append(ln.rstrip())
    return "\n".join(keep)


def ssh_script(host, user, script, timeout=600):
    b = base64.b64encode(("export LC_ALL=C.UTF-8 LANG=C.UTF-8\n" + script).encode()).decode()
    cmd = ("ssh -o StrictHostKeyChecking=no -o BatchMode=yes -o ConnectTimeout=10 "
           "%s@%s 'echo %s | base64 -d | bash'" % (user, host, b))
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        msg = _errors(r.stderr) or _errors(r.stdout)
        raise RuntimeError("host script failed rc=%d: %s" % (r.returncode, msg[-3000:]))
    return r.stdout


def load_json(p):
    with open(p) as f:
        return json.load(f)

SSH = ["ssh", "-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]


def mon(host, user, vmid, cmd, args=None, timeout=60):
    """One QMP command on the host, through Proxmox's own monitor helper."""
    perl = ("use PVE::QemuServer::Monitor qw(mon_cmd); use JSON; "
            "my $r = mon_cmd($ARGV[0], $ARGV[1], %{decode_json($ARGV[2])}); "
            "print encode_json(ref($r) ? $r : {}), qq{\n};")
    script = "perl -e '%s' %s %s '%s'" % (perl, vmid, cmd, json.dumps(args or {}))
    out = ssh_script(host, user, script, timeout=timeout).strip().splitlines()
    return json.loads(out[-1]) if out else {}


def local_ip_towards(host):
    out = subprocess.run(["ip", "-o", "route", "get", host], capture_output=True, text=True).stdout
    f = out.split()
    if "src" not in f:
        raise RuntimeError("no route to %s" % host)
    return f[f.index("src") + 1]


def answers(ip):
    """Does the node still answer ping? (no ping binary: cannot tell -> False,
    the MAC check on the host still guards against two live copies)"""
    try:
        return subprocess.run(["ping", "-c2", "-W1", ip], capture_output=True, timeout=10).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        log("cannot ping %s; relying on the host's MAC check" % ip)
        return False


def pick_point(nd, seq, at):
    pts = J.checkpoints(nd)
    if not pts:
        raise RuntimeError("no recoverable point in %s" % nd)
    if seq is not None:
        if seq not in dict(pts):
            raise RuntimeError("seq %d is not a recovery point" % seq)
        return seq, dict(pts)[seq]
    if at is not None:
        ok = [(s, t) for s, t in pts if t is not None and t <= at]
        if not ok:
            raise RuntimeError("no point at or before %s (oldest %s)" % (at, pts[0][1]))
        return ok[-1]
    return pts[-1]


def main():
    ap = argparse.ArgumentParser(prog="rkcdp-rebuild")
    ap.add_argument("--node", required=True)
    ap.add_argument("--host", required=True)
    ap.add_argument("--user", default="root")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--seq", type=int)
    g.add_argument("--at", type=float)
    ap.add_argument("--vmid", type=int)
    ap.add_argument("--storage", default="local-lvm")
    ap.add_argument("--bridge", help="default: the seed VM's bridge, else vmbr0")
    ap.add_argument("--journal", default="/replication/_kvmdr/rkcdp")
    ap.add_argument("--progress")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--stale-sec", type=float, default=10)
    a = ap.parse_args()

    nd = os.path.join(a.journal, a.node)
    pg = Progress(a.progress, a.node)
    stop = threading.Event()
    vmid = None
    started = False
    try:
        # 1 check
        seed = None if os.path.exists(os.path.join(nd, "base.raw")) else K.latest(nd)
        if seed is None and not os.path.exists(os.path.join(nd, "base.raw")):
            raise RuntimeError("%s has no seed in %s" % (a.node, nd))
        if seed:
            pg.step(1, "checking the seed of %s" % a.node)
            t, seed_raw, seed_meta = seed
            meta = K.load_json(seed_meta, {}) or {}
            vm = meta.get("vm") or {}
            node = {"mem_mb": vm.get("mem_mb"), "cpus": vm.get("cpus"), "macs": vm.get("macs") or {},
                    "firmware": vm.get("firmware", "efi"), "ips": meta.get("ips") or []}
            if not a.bridge and vm.get("bridge"):
                a.bridge = vm["bridge"]
            seq = None
            pg.d["seed"] = {"file": os.path.basename(seed_raw), "time": meta.get("time", t)}
            alive = [ip for ip in node["ips"][:1] if answers(ip)]
            if alive and not a.force:
                raise RuntimeError("%s still answers on %s; stop it first or use --force" % (a.node, alive[0]))
        else:
            pg.step(1, "checking recovery points for %s" % a.node)
            seq, t = pick_point(nd, a.seq, a.at)
            pg.d["point"] = {"seq": seq, "time": t}
            node = load_json(os.path.join(nd, "node.json")) if os.path.exists(os.path.join(nd, "node.json")) else {}
            st_path = os.path.join(nd, "status.json")
            if os.path.exists(st_path) and not a.force:
                age = time.time() - load_json(st_path).get("time", 0)
                if age < a.stale_sec:
                    raise RuntimeError("%s reported alive %.0fs ago; use --force to rebuild anyway" % (a.node, age))
        a.bridge = a.bridge or "vmbr0"
        mac = next(iter((node.get("macs") or {}).values()), None)
        if mac:
            out = ssh_script(a.host, a.user, f"""
for f in $(grep -lis 'virtio={mac}' /etc/pve/qemu-server/*.conf); do
  v=$(basename $f .conf); qm status $v | grep -q running && echo RUNNING=$v
done; true""", timeout=60)
            live = [ln[8:] for ln in out.splitlines() if ln.startswith("RUNNING=")]
            if live and not a.force:
                raise RuntimeError("VM %s with %s's MAC (%s) is still running on %s - stop it first, "
                                   "or two copies of the node will be live" % (",".join(live), a.node, mac, a.host))

        # 2 serve the seed / point
        port = {}
        ready = threading.Event()
        if seed:
            pg.step(2, "serving the seed of %s over NBD" % time.strftime("%Y-%m-%d %H:%M", time.localtime(pg.d["seed"]["time"])))
            th = threading.Thread(target=rkpit.serve_seed, daemon=True,
                                  args=(seed_raw, a.node, "0.0.0.0", 0, lambda p: (port.update(p=p), ready.set()), stop))
            size = os.path.getsize(seed_raw)
        else:
            pg.step(2, "serving point seq %d (%s) over NBD" % (seq, time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t or 0))))
            th = threading.Thread(target=rkpit.serve, daemon=True,
                                  args=(nd, seq, "0.0.0.0", 0, lambda p: (port.update(p=p), ready.set()), stop))
            size = os.path.getsize(os.path.join(nd, "base.raw"))
        th.start()
        if not ready.wait(120):
            raise RuntimeError("NBD export did not come up")
        me = local_ip_towards(a.host)

        # 3 create the VM with an empty volume behind alloc-track
        mem = int(node.get("mem_mb") or 4096)
        cpus = int(node.get("cpus") or 2)
        net = "virtio=%s,bridge=%s" % (mac, a.bridge) if mac else "virtio,bridge=%s" % a.bridge
        efi = node.get("firmware", "efi") == "efi"
        bios = "--bios ovmf --efidisk0 %s:1,efitype=4m,pre-enrolled-keys=0" % a.storage if efi else ""
        vmid_expr = str(a.vmid) if a.vmid else \
            "$(for n in $(seq 9100 9199); do qm status $n >/dev/null 2>&1 || { echo $n; break; }; done)"
        pg.step(3, "creating VM on %s (%d MB, %d cores, %s)" % (a.host, mem, cpus, "UEFI" if efi else "BIOS"))
        out = ssh_script(a.host, a.user, f"""set -e
V={vmid_expr}
test -n "$V" || {{ echo "no free vmid" >&2; exit 3; }}
qm create $V --name {a.node} --memory {mem} --cores {cpus} --cpu host --ostype l26 \
  --scsihw virtio-scsi-pci --net0 {net} --agent enabled=1 {bios} >/dev/null
# no fixed name: a UEFI VM's efidisk already took vm-$V-disk-0 (19 Oct);
# pvesm picks the next free one and prints it
VOL=$(pvesm alloc {a.storage} $V '' {(size + 1023) // 1024} | sed -n "s/.*successfully created '\\([^']*\\)'.*/\\1/p")
test -n "$VOL" || {{ echo "pvesm alloc gave no volume name" >&2; exit 4; }}
echo VMID=$V
echo VOL=$VOL
echo PATH=$(pvesm path $VOL)
""", timeout=300)
        kv = dict(ln.split("=", 1) for ln in out.splitlines() if "=" in ln)
        vmid, path, vol = kv["VMID"], kv["PATH"], kv["VOL"]
        pg.d["vmid"] = vmid
        qargs = ("-blockdev driver=nbd,node-name=rkcdp-src,server.type=inet,server.host=%s,"
                 "server.port=%d,export=%s,read-only=on,reconnect-delay=30 "
                 "-drive file.file.filename=%s,if=none,id=drive-rk0,format=alloc-track,"
                 "file.driver=raw,backing=rkcdp-src,auto-remove=on,cache=none,aio=native "
                 "-device virtio-scsi-pci,id=rkscsi "
                 "-device scsi-hd,bus=rkscsi.0,channel=0,scsi-id=0,lun=0,drive=drive-rk0,id=rk0,bootindex=100"
                 % (me, port["p"], a.node, path))
        ssh_script(a.host, a.user, "qm set %s --args %s >/dev/null" % (vmid, json.dumps(qargs)), timeout=60)

        # 4 boot
        pg.step(4, "starting VM %s from the %s (no copy first)" % (vmid, "seed" if seed else "point"))
        # qm start reports only "QEMU exited with code 1"; QEMU's own message
        # is in the task log, so print that on failure
        ssh_script(a.host, a.user, f"""qm start {vmid} && exit 0
echo "--- task log of the failed start:" >&2
U=$(pvenode task list --vmid {vmid} --typefilter qmstart --limit 1 --output-format json | python3 -c 'import json,sys; t=json.load(sys.stdin); print(t[0]["upid"] if t else "")')
test -n "$U" && pvenode task log "$U" >&2
exit 1""", timeout=300)
        started = True
        job = "rkcdp-stream"
        mon(a.host, a.user, vmid, "block-stream", {"job-id": job, "device": "drive-rk0"})
        ips = node.get("ips") or []
        if ips:
            for _ in range(150):
                if subprocess.run(["ping", "-c1", "-W1", ips[0]], capture_output=True).returncode == 0:
                    break
                time.sleep(2)
            else:
                log("VM %s started but %s not answering yet; streaming continues" % (vmid, ips[0]))

        # 5 stream the rest in the background
        pg.step(5, "%s is up as VM %s; copying the rest to %s" % (a.node, vmid, a.storage))
        t0, last = time.time(), None
        while True:
            jobs = mon(a.host, a.user, vmid, "query-block-jobs")
            j = next((x for x in (jobs if isinstance(jobs, list) else []) if x.get("device") == job), None)
            if j is None:
                break
            if j.get("status") in ("aborting", "concluded") and j.get("error"):
                raise RuntimeError("stream failed: %s" % j["error"])
            done, total = j.get("offset", 0), j.get("len", 0) or size
            el = time.time() - t0
            rate = done / el if el > 0 else 0
            pg.copy(done, total, round(rate / 1048576, 1), int((total - done) / rate) if rate > 0 else None)
            if last is None or int(done * 100 / total) != last:
                last = int(done * 100 / total) if total else 0
                log("stream %d%%" % last)
            time.sleep(3)
        nodes = mon(a.host, a.user, vmid, "query-named-block-nodes")
        names = {n.get("node-name") for n in (nodes if isinstance(nodes, list) else [])}
        drivers = {n.get("drv") for n in (nodes if isinstance(nodes, list) else [])}
        if "alloc-track" in drivers:
            raise RuntimeError("stream ended but alloc-track is still in place (stream did not complete)")
        if "rkcdp-src" in names:
            mon(a.host, a.user, vmid, "blockdev-del", {"node-name": "rkcdp-src"})
        stop.set()

        # make the config say what is running, for the next start
        ssh_script(a.host, a.user, f"""perl -MPVE::QemuConfig -e '
my $v = {vmid};
PVE::QemuConfig->lock_config($v, sub {{
  my $c = PVE::QemuConfig->load_config($v);
  delete $c->{{args}};
  $c->{{scsi0}} = "{vol},discard=on";
  $c->{{boot}} = "order=scsi0";
  PVE::QemuConfig->write_config($v, $c);
}});'""", timeout=60)
        pg.done("%s rebuilt as VM %s on %s from %s; fully local" % (
            a.node, vmid, a.host, "the seed of %s" % time.strftime("%Y-%m-%d %H:%M", time.localtime(pg.d["seed"]["time"]))
            if seed else "point seq %d" % seq))
        return 0
    except Exception as e:
        if started and vmid:
            # the VM's disk depends on this process: stop it rather than leave it half-backed
            log("stopping VM %s: the rebuild did not finish (%s)" % (vmid, e))
            try:
                ssh_script(a.host, a.user, "qm stop %s" % vmid, timeout=120)
            except Exception as e2:
                log("could not stop VM %s: %s" % (vmid, e2))
        pg.fail(e)
        sys.stderr.write("FAILED: %s\n" % e)
        return 1
    finally:
        stop.set()


if __name__ == "__main__":
    sys.exit(main())
