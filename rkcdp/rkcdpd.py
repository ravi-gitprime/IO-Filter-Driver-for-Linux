#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""
rkcdpd - journal every write of this node's disk for any-point recovery.

  dm-cdp ring  --->  <journal>/<node>/journal/seg-*.jnl   (rkjournal format)
                     <journal>/<node>/base.raw            (oldest point)

One loop, one thread, so ordering is never a question:
  * every ring record is appended to the journal in kernel order
  * a ring overflow (GAP_BEFORE) or the seed drain queues bitmap extents;
    the SAME loop re-reads them a chunk at a time and appends the content.
    A chunk read after record k already contains every write <= k (records
    are delivered only after the device acked them, in submission order);
    any later record for it is appended after it, so newest always wins.
  * every checkpoint_sec: fsfreeze /, S = seq_next, read the ring into
    memory until every record < S has arrived, thaw, then append those
    records, the checkpoint, and the rest. The checkpoint is exactly the
    frozen instant. Nothing touches the share while / is frozen.
  * after a reboot the node's last writes before shutdown were never
    journaled, so the disk is compared chunk by chunk with the journal and
    differences appended (resync) before the next checkpoint.
  * status.json is written by the loop itself: if the loop stalls, the
    heartbeat stops.

Config /etc/rkcdp/rkcdp.conf (JSON):
  device          omit = initramfs-wrapped root disk; or "/dev/sdb"
  dm_name         "rkcdp"
  journal         "/replication/_kvmdr/rkcdp"
  node            hostname
  base_copy_mbps  15     throttle for recovery / resync reads
  checkpoint_sec  5      how often to take a recoverable point
  window_sec      86400  oldest point kept; older is folded into base.raw
  freeze_cap_sec  2      longest / may stay frozen for one checkpoint
"""
import fcntl
import json
import os
import select
import signal
import socket
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dmcdp  # noqa: E402
import rkjournal as J  # noqa: E402

CONF = "/etc/rkcdp/rkcdp.conf"
READ_SZ = 16 << 20
CHUNK = 4 << 20
DIFF_BLK = 64 << 10      # granularity of what a compare appends

stop = False


def log(msg):
    sys.stderr.write("rkcdpd: %s\n" % msg)
    sys.stderr.flush()


def on_sig(*_):
    global stop
    stop = True


def run(cmd, check=True):
    return subprocess.run(cmd, check=check, capture_output=True, text=True)


def load_conf():
    conf = {"device": None, "dm_name": "rkcdp", "journal": "/replication/_kvmdr/rkcdp",
            "node": socket.gethostname(), "base_copy_mbps": 15,
            "checkpoint_sec": 5, "window_sec": 86400, "freeze_cap_sec": 2}
    if os.path.exists(CONF):
        with open(CONF) as f:
            conf.update(json.load(f))
    return conf


def blockdev_sectors(dev):
    return int(run(["blockdev", "--getsz", dev]).stdout.strip())


def root_disk():
    src = run(["findmnt", "-n", "-o", "SOURCE", "/"]).stdout.strip()
    name = os.path.basename(os.path.realpath(src))
    return "/dev/" + os.path.basename(os.path.realpath("/sys/class/block/%s/.." % name))


def table_device(name):
    tbl = run(["dmsetup", "table", name]).stdout.split()
    if len(tbl) < 5 or tbl[2] != "cdp":
        raise SystemExit("dm %s is not a cdp target: %s" % (name, " ".join(tbl)))
    return "/dev/" + os.path.basename(os.path.realpath("/sys/dev/block/" + tbl[3]))


def ensure_target(conf):
    """Adopt the existing mapping or create one. Returns /dev/cdpN."""
    name = conf["dm_name"]
    st = run(["dmsetup", "status", name], check=False)
    if st.returncode == 0:
        conf["device"] = table_device(name)
    else:
        if not conf.get("device"):
            raise SystemExit("root disk %s is not wrapped: install the initramfs hook and reboot, "
                             "or set 'device' in %s to a non-root disk" % (root_disk(), CONF))
        if run(["lsmod"]).stdout.find("dm_cdp") < 0:
            run(["modprobe", "dm-cdp"])
        run(["dmsetup", "create", name, "--table",
             "0 %d cdp %s 0" % (blockdev_sectors(conf["device"]), conf["device"])])
        st = run(["dmsetup", "status", name])
        log("attached %s as /dev/mapper/%s" % (conf["device"], name))
    fields = st.stdout.split()
    if len(fields) < 4 or fields[2] != "cdp":
        raise SystemExit("dm %s is not a cdp target: %s" % (name, st.stdout.strip()))
    return "/dev/" + fields[3]


def write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def boot_id():
    try:
        with open("/proc/sys/kernel/random/boot_id") as f:
            return f.read().strip()
    except OSError:
        return None


def load_json(path, default=None):
    if os.path.exists(path):
        with open(path) as f:
            return json.load(f)
    return default


class Throttle:
    """Keep a byte stream at or under mbps (0 = unlimited)."""

    def __init__(self, mbps):
        self.rate = float(mbps or 0) * 1048576
        self.t0 = time.time()
        self.done = 0

    def account(self, n):
        self.done += n
        if self.rate <= 0:
            return
        ahead = self.done / self.rate - (time.time() - self.t0)
        if ahead > 0:
            time.sleep(min(ahead, 1.0))


SEED_CHUNK = 65536



# ====================================================================== device
class Device:
    """The real node: dm-cdp ring + bitmap, the wrapped disk, fsfreeze of /.
    Tests substitute a simulated device with the same methods."""

    def __init__(self, conf):
        self.conf = conf
        self.cdp_path = ensure_target(conf)
        self.dm_dev = "/dev/mapper/" + conf["dm_name"]
        self.fd = os.open(self.cdp_path, os.O_RDONLY | os.O_NONBLOCK)
        try:
            fcntl.ioctl(self.fd, dmcdp.IOC_RESET_STATS)
        except OSError:
            pass
        self.disk = os.open(self.dm_dev, os.O_RDONLY)
        self.size = self.status()["dev_sectors"] * 512
        self.poller = select.poll()
        self.poller.register(self.fd, select.POLLIN)
        self.boot_id = boot_id()

    def status(self):
        return dmcdp.status(self.fd)

    def wait(self, ms):
        self.poller.poll(ms)

    def read_ring(self):
        try:
            return os.read(self.fd, READ_SZ)
        except BlockingIOError:
            return b""

    def read_disk(self, off, n):
        return os.pread(self.disk, n, off)

    def take_bitmap(self):
        """Read-and-clear the dirty bitmap -> [(off, len)] in bytes."""
        bm, chunk, nbits = dmcdp.read_bitmap(self.fd, clear=True)
        return [(s * 512, n * 512) for s, n in dmcdp.bitmap_extents(bm, chunk, nbits)]

    def freeze(self):
        r = subprocess.run(["fsfreeze", "-f", "/"], capture_output=True, text=True, timeout=10)
        if r.returncode != 0:
            raise OSError((r.stderr or "").strip()[:80] or "fsfreeze -f failed")

    def thaw(self):
        subprocess.run(["fsfreeze", "-u", "/"], capture_output=True, timeout=10)


# ====================================================================== daemon
class Daemon:
    def __init__(self, conf, dev, clock=time.time):
        self.conf, self.dev, self.clock = conf, dev, clock
        self.root = os.path.join(conf["journal"], conf["node"])
        os.makedirs(self.root, exist_ok=True)
        self.size = dev.size
        self.ckpt_sec = float(conf.get("checkpoint_sec") or 5)
        self.window_sec = float(conf.get("window_sec") or 86400)
        self.freeze_cap = float(conf.get("freeze_cap_sec") or 2)
        self.thr = Throttle(conf.get("base_copy_mbps") or 0)
        self.p = lambda n: os.path.join(self.root, n)
        self.manifest = load_json(self.p("manifest.json")) or {}
        self.manifest.update({"node": conf["node"], "size": self.size, "format": "journal-1"})
        self.w = None                 # journal writer; None until a base exists
        self.work = []                # [(off, len)] still to re-read into the journal
        self.work_total = self.work_done = 0
        self.gate = 0                 # no re-read before every record below this seq is consumed
        self.dview = None             # {"view", "touched"} while re-reading queued extents
        self.resync = None            # {"pos", "view", "touched"} while comparing after a reboot
        self.kseq = None              # last kernel seq appended
        self.records = self.bytes = 0
        self.last_ckpt_try = 0.0
        self.last_retain = 0.0
        self.last_status = 0.0
        self.note = None              # last notable event, shown in status
        self.points = []              # [(seq, time)] recoverable, oldest first; main loop only
        self.retainer = None
        self.folded_to = None         # set by the retention thread

    # ------------------------------------------------------------- startup
    def start(self):
        st = self.dev.status()
        if self.kseq is None and st["ring_used"] == 0:
            self.kseq = st["seq_next"] - 1          # nothing in flight: all earlier seqs are gone
        base = self.p("base.raw")
        old = self.p("replica.raw")
        # fresh seed = seeded this boot AND no daemon has applied anything to it
        # since (the old replica.raw daemon set base_end_seq and parked records
        # in pending.bin; its bitmap is long cleared). Anything else is a
        # migration: compare the whole disk instead of trusting the bitmap.
        seeded = ((self.manifest.get("seeded") or {}).get("boot_id") == self.dev.boot_id
                  and "base_end_seq" not in self.manifest
                  and not os.path.exists(self.p("pending.bin")))
        if not os.path.exists(base) and os.path.exists(old) and seeded:
            self._adopt(old, drain=True)                     # fresh seed, this boot
        elif not os.path.exists(base) and os.path.exists(old):
            self._adopt(old, drain=False)                    # pre-journal replica: compare it
            self._start_resync("migrated from replica.raw")
        elif os.path.exists(base):
            self._open_writer()
            rec = load_json(self.p("recovery.json"))
            if rec:                                          # crash during a drain: redo it
                self._queue(rec["extents"], persist=False)
            if self.manifest.get("boot_id") != self.dev.boot_id:
                self._start_resync("node rebooted")
        else:
            log("waiting for seed (rkcdp-seed); nothing journaled until then")

    def _adopt(self, replica, drain):
        os.rename(replica, self.p("base.raw"))
        for junk in ("seed.raw", "pending.bin"):
            if os.path.exists(self.p(junk)):
                os.unlink(self.p(junk))
        J.write_meta(self.root, {"folded_seq": 0, "time": None})   # base alone is no point
        self._open_writer()
        if drain:
            self._queue(self.dev.take_bitmap())
            log("seed adopted (boot %s); draining changes since boot" % self.dev.boot_id[:8])

    def _open_writer(self):
        # roll every 30 s: the storage host locks every segment but the open one
        self.w = J.Writer(self.root, seg_sec=float(self.conf.get("segment_sec") or 30), clock=self.clock)
        self.points = J.checkpoints(self.root)

    # ------------------------------------------------------------- re-read work
    def _queue(self, extents, persist=True):
        """Add ranges to re-read, merged with what is already queued: one later
        read of a chunk covers every write before it, so overlap is waste
        (repeated overflows otherwise grow the backlog without bound)."""
        # The ring may still hold records submitted before this bitmap was
        # taken. A chunk read now has their data AND any later write; if one of
        # those later writes was dropped (ring full), appending the older
        # record after the chunk would put stale data back over it. So no
        # chunk is read until every record submitted before now is consumed.
        self.gate = max(self.gate, self.dev.status()["seq_next"])
        before = sum(n for _, n in self.work)
        ranges = sorted([tuple(e) for e in extents] + self.work)
        merged = []
        for off, n in ranges:
            if merged and off <= merged[-1][0] + merged[-1][1]:
                end = max(merged[-1][0] + merged[-1][1], off + n)
                merged[-1] = (merged[-1][0], end - merged[-1][0])
            else:
                merged.append((off, n))
        self.work = merged
        self.work_total += sum(n for _, n in merged) - before
        if persist:
            write_json(self.p("recovery.json"), {"extents": self.work, "time": self.clock()})

    def _gate_open(self, pending):
        """True once every record submitted before the last bitmap take has
        been appended (or dropped: then its chunk is in the queue)."""
        if self.kseq is not None and self.kseq >= self.gate - 1:
            return True
        return not pending and self.dev.status()["ring_used"] == 0

    def _step_work(self):
        """Re-read one chunk of queued extents; append it only where it differs
        from what the journal already holds. Same thread as the ring, so the
        chunk lands after every record already appended.

        The bitmap marks every block written since boot (or since an
        overflow), most of which the seed copy - or the journal - already has.
        Appending them blind stored them twice: on 6 Oct tgt11's drain was
        journaling GBs the seed had just copied. So compare, like resync: a
        chunk the journal has moved on since the view was opened is taken
        from the disk as is (the view is stale there)."""
        if self.dview is None:
            self.dview = {"view": J.PointView(self.root, tail=True), "touched": set()}
        dv = self.dview
        off, n = self.work[0]
        k = min(n, CHUNK)
        span = range(off // CHUNK, (off + k - 1) // CHUNK + 1)
        if any(c in dv["touched"] for c in span):
            self._append_read(off, k)
        else:
            disk = self.dev.read_disk(off, k)
            self.thr.account(len(disk))
            self._append_diff(off, disk, dv["view"].read(off, k))
        self.work_done += k
        if k == n:
            self.work.pop(0)
        else:
            self.work[0] = (off + k, n - k)
        if not self.work:
            dv["view"].close()
            self.dview = None
            if os.path.exists(self.p("recovery.json")):
                os.unlink(self.p("recovery.json"))
            log("re-read done: %d MiB" % (self.work_total >> 20))
            self.work_total = self.work_done = 0

    def _append_read(self, off, n):
        data = self.dev.read_disk(off, n)
        self.thr.account(len(data))
        self.w.write(self.w.last_seq + 1, self.clock(), off, data)

    def _append_diff(self, off, disk, have):
        """Append only the DIFF_BLK runs of disk that differ from what the
        journal holds (have), adjacent runs merged into one record."""
        if disk == have:
            return
        run = None
        for i in range(0, len(disk), DIFF_BLK):
            if disk[i:i + DIFF_BLK] != have[i:i + DIFF_BLK]:
                run = (run[0], i + DIFF_BLK) if run else (i, i + DIFF_BLK)
            elif run:
                self.w.write(self.w.last_seq + 1, self.clock(), off + run[0], disk[run[0]:run[1]])
                run = None
        if run:
            self.w.write(self.w.last_seq + 1, self.clock(), off + run[0], disk[run[0]:min(run[1], len(disk))])

    def _start_resync(self, why):
        log("resync (%s): comparing the disk with the journal" % why)
        self.resync = {"pos": 0, "view": J.PointView(self.root, tail=True), "touched": set()}
        self.note = "resync: " + why

    def _step_resync(self):
        rs = self.resync
        off = rs["pos"]
        n = min(CHUNK, self.size - off)
        if off // CHUNK in rs["touched"]:
            self._append_read(off, n)               # journal moved since the view: take the disk
        else:
            disk = self.dev.read_disk(off, n)
            self.thr.account(len(disk))
            self._append_diff(off, disk, rs["view"].read(off, n))
        rs["pos"] = off + n
        if rs["pos"] >= self.size:
            rs["view"].close()
            self.resync = None
            log("resync done")

    def busy(self):
        return bool(self.work) or self.resync is not None

    # ------------------------------------------------------------- ring
    def consume(self, buf):
        """Append every complete record in buf; return the unconsumed tail."""
        off = 0
        for r, payload in dmcdp.iter_records(buf):
            self._apply(r, payload)
            off += r.rec_len
        return buf[off:]

    def _apply(self, r, payload):
        if r.flags & dmcdp.F_GAP_BEFORE and self.w is not None:
            ext = self.dev.take_bitmap()            # lost writes are in the bitmap
            log("ring overflow before seq %d: re-reading %d MiB" % (r.seq, sum(n for _, n in ext) >> 20))
            self._queue(ext)
        self.kseq = r.seq
        if self.w is None or r.flags & dmcdp.F_ERROR:
            return                                  # no base yet: the bitmap covers it
        off, t = r.sector * 512, r.ts_ns / 1e9
        if r.type == dmcdp.REC_WRITE:
            self.w.write(self.w.last_seq + 1, t, off, payload)
            self.bytes += r.len
        elif r.type in (dmcdp.REC_DISCARD, dmcdp.REC_ZERO):
            self.w.zero(self.w.last_seq + 1, t, off, r.len)
        else:
            return
        self.records += 1
        span = range(off // CHUNK, (off + max(r.len, 1) - 1) // CHUNK + 1)
        if self.resync is not None:
            self.resync["touched"].update(span)
        if self.dview is not None:
            self.dview["touched"].update(span)

    # ------------------------------------------------------------- checkpoint
    def checkpoint(self, pending=b""):
        """Freeze /, collect every record submitted before the freeze, thaw,
        append them, then the checkpoint. Returns (checkpoint seq or None,
        unconsumed tail)."""
        t0 = self.clock()
        thawed = threading.Event()
        capped = threading.Event()

        def thaw():
            if not thawed.is_set():
                thawed.set()
                self.dev.thaw()

        def watchdog():
            if not thawed.wait(self.freeze_cap):
                capped.set()
                thaw()

        try:
            self.dev.freeze()
        except OSError as e:
            self.note = "checkpoint: freeze refused (%s)" % e
            return None, pending
        threading.Thread(target=watchdog, daemon=True).start()
        buf = pending
        lost = False
        try:
            st0 = self.dev.status()
            s_next = st0["seq_next"]
            while not capped.is_set():
                if self.dev.status()["overflows"] > st0["overflows"]:
                    lost = True                      # a record before s_next was dropped:
                    break                            # it will never arrive, stop waiting
                last = self._last_seq_in(buf)
                if (last if last is not None else self.kseq or -1) >= s_next - 1 or s_next == 0:
                    break
                data = self.dev.read_ring()          # memory only: no share I/O while frozen
                if data:
                    buf += data
                else:
                    self.dev.wait(20)
        finally:
            thaw()
        if capped.is_set():
            self.note = "checkpoint abandoned: freeze hit the %.0fs cap" % self.freeze_cap
            log(self.note)
            return None, self.consume(buf)
        cut = self._cut_at(buf, s_next)
        self.consume(buf[:cut])                      # whole records only: no tail
        if lost and not self.work:
            self._queue(self.dev.take_bitmap())      # the GAP record may not have come yet
        if self.busy():
            self.note = "checkpoint abandoned: ring overflow during freeze"
            return None, self.consume(buf[cut:])
        seq = self.w.last_seq + 1
        self.w.checkpoint(seq, t0)
        self.points.append((seq, t0))
        tail = self.consume(buf[cut:])
        if self.manifest.get("boot_id") != self.dev.boot_id or "base_end_seq" not in self.manifest:
            self.manifest.update({"boot_id": self.dev.boot_id, "base_end_seq": seq})
            write_json(self.p("manifest.json"), self.manifest)
        self.note = None
        return seq, tail

    @staticmethod
    def _last_seq_in(buf):
        last = None
        for r, _ in dmcdp.iter_records(buf):
            last = r.seq
        return last

    @staticmethod
    def _cut_at(buf, s_next):
        """Byte offset of the first record with seq >= s_next (or end)."""
        off = 0
        for r, _ in dmcdp.iter_records(buf):
            if r.seq >= s_next:
                return off
            off += r.rec_len
        return off

    # ------------------------------------------------------------- loop
    def step(self, pending=b""):
        """One iteration. Returns the unconsumed ring tail."""
        busy = self.w is not None and self.busy()
        self.dev.wait(0 if busy else 200)
        data = self.dev.read_ring()
        if data:
            pending = self.consume(pending + data)
        if self.w is None:
            if (load_json(self.p("manifest.json")) or {}).get("seeded"):
                self.manifest.update(load_json(self.p("manifest.json")))
                self.start()
            return pending
        if self.work:
            if self._gate_open(pending):
                self._step_work()
        elif self.resync is not None:
            self._step_resync()
        now = self.clock()
        if not self.busy() and now - self.last_ckpt_try >= self.ckpt_sec:
            self.last_ckpt_try = now
            _, pending = self.checkpoint(pending)
        if self.folded_to is not None:
            f, self.folded_to = self.folded_to, None
            self.points = [p for p in self.points if p[0] >= f]
        if now - self.last_retain >= 60 and self._store_guards(now):
            self.last_retain = now                  # rkcdp-store folds; just track the oldest point
            f = J.read_meta(self.root)["folded_seq"]
            self.points = [p for p in self.points if p[0] >= f]
        elif now - self.last_retain >= 60 and not (self.retainer and self.retainer.is_alive()):
            self.last_retain = now
            self.retainer = threading.Thread(target=self._retain, args=(now,), daemon=True)
            self.retainer.start()
        if now - self.last_status >= 1:
            self.last_status = now
            self.write_status()
        return pending

    def _store_guards(self, now):
        """True while rkcdp-store on the storage host owns locking + retention
        (it writes store.json every few seconds). This node then never folds:
        it could not anyway, the base and closed segments are immutable."""
        st = load_json(self.p("store.json")) or {}
        return bool(st.get("locked")) and now - float(st.get("time") or 0) < 120

    def _retain(self, now):
        """Fold points older than the window into base.raw. Own thread: a long
        fold must never stall the ring. Only whole closed segments are deleted;
        the writer only ever appends to the newest."""
        try:
            J.retain(self.root, self.window_sec, now)
            self.folded_to = J.read_meta(self.root)["folded_seq"]   # main loop prunes
        except Exception as e:
            self.note = "retention: %s" % e
            log(self.note)

    def state(self):
        if self.w is None:
            return "WAITING"
        if self.work:
            return "RECOVERING"
        if self.resync is not None:
            return "RESYNC"
        return "CDP"

    def write_status(self):
        st = self.dev.status()
        pts = list(self.points)
        busy_total = self.work_total if self.work else (self.size if self.resync else None)
        busy_done = self.work_done if self.work else (self.resync["pos"] if self.resync else None)
        write_json(self.p("status.json"), {
            "node": self.conf["node"], "state": self.state(), "time": self.clock(),
            "boot_id": self.dev.boot_id, "kseq": self.kseq, "seq_next": st["seq_next"],
            "ring_used": st["ring_used"], "ring_size": st["ring_size"], "overflows": st["overflows"],
            "records": self.records, "bytes": self.bytes,
            "recovery_done": busy_done, "recovery_total": busy_total,
            "consistent": ({"seq": pts[-1][0], "time": pts[-1][1]} if pts else None),
            "points": {"count": len(pts), "oldest": pts[0][1] if pts else None,
                       "newest": pts[-1][1] if pts else None},
            "note": self.note,
        })

    def run(self):
        self.start()
        threading.Thread(target=self._node_json_loop, daemon=True).start()
        pending = b""
        while not stop:
            try:
                pending = self.step(pending)
            except OSError as e:
                log("loop error: %s" % e)
                time.sleep(1)
        if self.w is not None:
            self.consume(pending + self.dev.read_ring())
            self.w.close()
        self.write_status()
        log("stopped")

    def _node_json_loop(self):
        while not stop:
            try:
                write_json(self.p("node.json"), node_json(self.conf, self.size))
            except Exception as e:
                log("node.json: %s" % e)
            time.sleep(3600)


def node_json(conf, size):
    macs = {}
    for n in os.listdir("/sys/class/net"):
        if n == "lo":
            continue
        try:
            with open("/sys/class/net/%s/address" % n) as f:
                macs[n] = f.read().strip()
        except OSError:
            pass
    mem_kb = 0
    with open("/proc/meminfo") as f:
        for line in f:
            if line.startswith("MemTotal:"):
                mem_kb = int(line.split()[1])
    return {"hostname": socket.gethostname(), "device": conf["device"], "disk_bytes": size,
            "cpus": os.cpu_count(), "mem_mb": mem_kb // 1024, "macs": macs,
            "ips": run(["hostname", "-I"], check=False).stdout.split(),
            "firmware": "efi" if os.path.exists("/sys/firmware/efi") else "bios", "time": time.time()}


def main():
    signal.signal(signal.SIGTERM, on_sig)
    signal.signal(signal.SIGINT, on_sig)
    conf = load_conf()
    Daemon(conf, Device(conf)).run()


if __name__ == "__main__":
    import rkver
    rkver.handle_argv("rkcdpd")
    main()
