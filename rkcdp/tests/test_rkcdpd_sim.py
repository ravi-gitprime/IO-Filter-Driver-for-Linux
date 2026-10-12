"""Simulated dm-cdp node: every checkpoint rkcdpd takes must read back as
exactly the disk at the moment of the freeze - through delayed delivery,
ring overflows, a seed copied while writes run, discards, and a reboot
that loses the last writes."""
import json, os, random, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import dmcdp, rkcdpd, rkjournal as J

SIZE = 8 << 20
rkcdpd.CHUNK = 256 << 10
BM_CHUNK = 64 << 10


class FakeDev:
    def __init__(self, rnd, disk=None, boot="boot-1", ring_cap=1 << 20):
        self.rnd, self.size, self.boot_id = rnd, SIZE, boot
        self.disk = disk if disk is not None else bytearray(SIZE)
        self.seq = 0
        self.inflight = []           # acked, not yet in the ring (submission order)
        self.ring = bytearray()
        self.ring_cap = ring_cap
        self.gap = False
        self.overflows = 0
        self.bitmap = set()
        self.frozen = False
        self.snap = None

    # --- the "workload"
    def write(self, off, data):
        assert not self.frozen
        self.disk[off:off + len(data)] = data
        self._rec(dmcdp.REC_WRITE, off, len(data), bytes(data))

    def discard(self, off, n):
        assert not self.frozen
        self.disk[off:off + n] = bytes(n)
        self._rec(dmcdp.REC_DISCARD, off, n, b"")

    def lost_write(self, off, data):          # written during shutdown, never captured
        self.disk[off:off + len(data)] = data

    def _rec(self, t, off, n, payload):
        for c in range(off // BM_CHUNK, (off + n - 1) // BM_CHUNK + 1):
            self.bitmap.add(c)
        self.inflight.append(dmcdp.pack_rec(t, 0, self.seq, off // 512, n, 0, payload))
        self.seq += 1

    def _deliver(self, k):
        for _ in range(min(k, len(self.inflight))):
            rec = bytearray(self.inflight.pop(0))
            if len(self.ring) + len(rec) > self.ring_cap:
                self.overflows += 1
                self.gap = True               # dropped; its chunk is in the bitmap
                continue
            if self.gap:
                flags = int.from_bytes(rec[8:12], "little") | dmcdp.F_GAP_BEFORE
                rec[8:12] = flags.to_bytes(4, "little")
                self.gap = False
            self.ring += rec

    # --- Device interface
    def status(self):
        # the kernel reserves a record's ring slot at submission, so ring_used
        # counts records not yet delivered too
        used = len(self.ring) + sum(len(r) for r in self.inflight)
        return {"seq_next": self.seq, "ring_used": used, "ring_size": self.ring_cap,
                "overflows": self.overflows, "dev_sectors": SIZE // 512}

    def wait(self, ms):
        pass

    def read_ring(self):
        self._deliver(len(self.inflight) if self.frozen else self.rnd.randint(0, 40))
        k = len(self.ring) if self.frozen else self.rnd.randint(0, len(self.ring))
        out = bytes(self.ring[:k])               # a read may stop mid-record
        del self.ring[:k]
        return out

    def read_disk(self, off, n):
        return bytes(self.disk[off:off + n])

    def take_bitmap(self):
        runs, out = [], sorted(self.bitmap)       # merged runs, like dmcdp.bitmap_extents
        self.bitmap.clear()
        for c in out:
            if runs and runs[-1][1] == c:
                runs[-1][1] = c + 1
            else:
                runs.append([c, c + 1])
        return [(a * BM_CHUNK, (b - a) * BM_CHUNK) for a, b in runs]

    def freeze(self):
        self.frozen, self.snap = True, bytes(self.disk)

    def thaw(self):
        self.frozen = False


def workload(dev, rnd, n):
    for _ in range(n):
        x = rnd.random()
        if x < 0.07:
            ln = rnd.randint(1, 256 << 10) // 512 * 512 or 512
            dev.discard(rnd.randrange(0, SIZE - ln) // 512 * 512, ln)
        else:
            ln = rnd.choice([512, 4096, 16384, 65536, 262144])
            dev.write(rnd.randrange(0, SIZE - ln) // 512 * 512, rnd.randbytes(ln))


class Clock:
    def __init__(self): self.t = 1_000_000.0
    def __call__(self): self.t += 0.5; return self.t


def run_until_quiet(d, dev, snaps, pending, steps):
    for _ in range(steps):
        before = len(d.points)
        pending = d.step(pending)
        if len(d.points) > before:
            snaps[d.points[-1][0]] = dev.snap
    return pending


def verify(root, snaps):
    pts = J.checkpoints(root)
    assert pts, "no points"
    for s, _ in pts:
        v = J.PointView(root, s)
        assert v.read(0, SIZE) == snaps[s], "point %d differs from the frozen disk" % s
        v.close()
    return len(pts)


def scenario(seed, ring_cap):
    rnd = random.Random(seed)
    tmp = tempfile.mkdtemp()
    conf = {"journal": tmp, "node": "n1", "device": None, "base_copy_mbps": 0,
            "checkpoint_sec": 3, "window_sec": 10 ** 9, "freeze_cap_sec": 1}
    root = os.path.join(tmp, "n1")
    os.makedirs(root)
    dev = FakeDev(rnd, ring_cap=ring_cap)
    workload(dev, rnd, 300)
    dev.inflight.clear(); dev.ring.clear()      # written before rkcdpd: bitmap only
    # seed: copied chunk by chunk WHILE writes continue (a smear)
    rep = bytearray(SIZE)
    for off in range(0, SIZE, 1 << 20):
        rep[off:off + (1 << 20)] = dev.disk[off:off + (1 << 20)]
        workload(dev, rnd, 3)
    open(os.path.join(root, "replica.raw"), "wb").write(rep)
    json.dump({"seeded": {"boot_id": dev.boot_id, "time": 1}}, open(os.path.join(root, "manifest.json"), "w"))

    clock = Clock()
    d = rkcdpd.Daemon(conf, dev, clock=clock)
    d.start()
    snaps, pending = {}, b""
    for _ in range(150):
        workload(dev, rnd, rnd.randint(0, 25))
        pending = run_until_quiet(d, dev, snaps, pending, 3)
    pending = run_until_quiet(d, dev, snaps, pending, 60)
    n1 = verify(root, snaps)
    d.w.close()

    # reboot: last writes never captured, new boot, ring/bitmap reset
    dev.lost_write(4096, b"Z" * 70000)
    dev2 = FakeDev(rnd, disk=dev.disk, boot="boot-2", ring_cap=ring_cap)
    d2 = rkcdpd.Daemon(conf, dev2, clock=clock)
    d2.start()
    assert d2.resync is not None, "reboot must resync"
    snaps2 = dict(snaps)
    pending = b""
    for _ in range(150):
        workload(dev2, rnd, rnd.randint(0, 25))
        pending = run_until_quiet(d2, dev2, snaps2, pending, 3)
    pending = run_until_quiet(d2, dev2, snaps2, pending, 60)
    n2 = verify(root, snaps2)
    assert n2 > n1, "no checkpoints after the reboot"
    return n1, n2, dev.overflows + dev2.overflows


if __name__ == "__main__":
    for seed in range(4):
        for cap in (64 << 20, 3 << 20):        # roomy ring, and one that overflows
            n1, n2, ov = scenario(seed, cap)
            print("ok seed=%d ring=%dK points=%d->%d overflows=%d" % (seed, cap >> 10, n1, n2, ov))


def drain_skips_what_the_seed_has(seed):
    """6 Oct: tgt11's drain journaled every block written since boot, though
    the seed copy already held them - GBs stored twice. The drain must journal
    only blocks that differ from the seed."""
    rnd = random.Random(seed)
    tmp = tempfile.mkdtemp()
    conf = {"journal": tmp, "node": "n1", "device": None, "base_copy_mbps": 0,
            "checkpoint_sec": 3, "window_sec": 10 ** 9, "freeze_cap_sec": 1}
    root = os.path.join(tmp, "n1")
    os.makedirs(root)
    dev = FakeDev(rnd)
    workload(dev, rnd, 300)                       # since boot: most of the disk is dirty
    dev.inflight.clear(); dev.ring.clear()
    dirty = sum(n for _, n in [(a, b) for a, b in [(c * BM_CHUNK, BM_CHUNK) for c in dev.bitmap]])
    rep = bytearray(dev.disk)                     # seed copy; then one write lands mid-copy
    dev.lost_write(0, b"Q" * 4096)                # changed after the copy, before rkcdpd
    dev.bitmap.add(0)
    open(os.path.join(root, "replica.raw"), "wb").write(rep)
    json.dump({"seeded": {"boot_id": dev.boot_id, "time": 1}}, open(os.path.join(root, "manifest.json"), "w"))
    d = rkcdpd.Daemon(conf, dev, clock=Clock())
    d.start()
    snaps = {}
    run_until_quiet(d, dev, snaps, b"", 400)
    assert not d.work, "drain did not finish"
    jbytes = sum(os.path.getsize(p) for p in J.segments(root))
    verify(root, snaps)
    assert jbytes < rkcdpd.DIFF_BLK + (8 << 10), "journal %d bytes for %d dirty: drain stored the seed again" % (jbytes, dirty)
    return dirty, jbytes


if __name__ == "__main__":
    for seed in range(3):
        dirty, jb = drain_skips_what_the_seed_has(seed)
        print("ok drain seed=%d dirty=%dK journal=%dK" % (seed, dirty >> 10, jb >> 10))


def drain_covers_only_the_copy(seed):
    """12 Oct: tgt11, up for days, drained ~30% of its disk - every block written
    since boot - though the seed copy held them. rkcdp-seed now clears the
    bitmap (/ frozen) before copying, so the drain reads only what changed
    while the copy ran. Every point must still read back exactly."""
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "rkseed", os.path.join(os.path.dirname(__file__), "..", "rkcdp-seed.py"))
    S = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(S)

    rnd = random.Random(seed)
    tmp = tempfile.mkdtemp()
    conf = {"journal": tmp, "node": "n1", "device": None, "base_copy_mbps": 0,
            "checkpoint_sec": 3, "window_sec": 10 ** 9, "freeze_cap_sec": 1}
    root = os.path.join(tmp, "n1")
    os.makedirs(root)
    dev = FakeDev(rnd)
    workload(dev, rnd, 2000)                        # days of uptime: the whole disk is dirty
    dev.inflight.clear(); dev.ring.clear()
    since_boot = len(dev.bitmap) * BM_CHUNK
    order = []
    S.clear_bitmap_quiesced(lambda: (order.append("freeze"), dev.freeze()),
                            lambda: (order.append("clear"), dev.bitmap.clear()),
                            lambda: (order.append("thaw"), dev.thaw()))
    assert order == ["freeze", "clear", "thaw"], order
    rep = bytearray(SIZE)                           # copy WHILE writes continue
    for off in range(0, SIZE, 1 << 20):
        rep[off:off + (1 << 20)] = dev.disk[off:off + (1 << 20)]
        workload(dev, rnd, 2)
    during = len(dev.bitmap) * BM_CHUNK
    open(os.path.join(root, "replica.raw"), "wb").write(rep)
    json.dump({"seeded": {"boot_id": dev.boot_id, "time": 1}}, open(os.path.join(root, "manifest.json"), "w"))
    d = rkcdpd.Daemon(conf, dev, clock=Clock())
    d.start()
    drained = d.work_total
    snaps, pending = {}, b""
    for _ in range(60):
        workload(dev, rnd, rnd.randint(0, 10))
        pending = run_until_quiet(d, dev, snaps, pending, 3)
    run_until_quiet(d, dev, snaps, pending, 60)
    verify(root, snaps)
    assert drained <= during, "drain %d > dirtied during the copy %d" % (drained, during)
    assert drained < since_boot / 2, "drain %d ~ since boot %d" % (drained, since_boot)
    return since_boot, during, drained


if __name__ == "__main__":
    for seed in range(3):
        sb, du, dr = drain_covers_only_the_copy(seed)
        print("ok seed-drain seed=%d since-boot=%dK during-copy=%dK drained=%dK" % (seed, sb >> 10, du >> 10, dr >> 10))


def ring_backlog_not_journaled(seed, ring_cap):
    """12 Oct: rkcdpd was stopped before a reseed; the ring kept every write
    since then and rkcdpd journaled the whole backlog (555 MB) on start, though
    the copy already had it. rkcdp-seed now empties the ring at the frozen
    instant it clears the bitmap: the journal starts at the copy."""
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "rkseed", os.path.join(os.path.dirname(__file__), "..", "rkcdp-seed.py"))
    S = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(S)

    rnd = random.Random(seed)
    tmp = tempfile.mkdtemp()
    conf = {"journal": tmp, "node": "n1", "device": None, "base_copy_mbps": 0,
            "checkpoint_sec": 3, "window_sec": 10 ** 9, "freeze_cap_sec": 1}
    root = os.path.join(tmp, "n1")
    os.makedirs(root)
    dev = FakeDev(rnd, ring_cap=ring_cap)
    workload(dev, rnd, 600)                         # rkcdpd stopped: all of this waits in the ring
    backlog = sum(len(r) for r in dev.inflight) + len(dev.ring)

    def clear():
        dev.bitmap.clear()
        return S.empty_ring(dev.read_ring)          # frozen: read_ring delivers everything
    S.clear_bitmap_quiesced(dev.freeze, clear, dev.thaw)
    assert not dev.inflight and not dev.ring
    w0 = dev.seq
    rep = bytearray(SIZE)
    written = 0
    for off in range(0, SIZE, 1 << 20):
        rep[off:off + (1 << 20)] = dev.disk[off:off + (1 << 20)]
        before = sum(len(r) for r in dev.inflight)
        workload(dev, rnd, 2)
        written += sum(len(r) for r in dev.inflight) - before
    open(os.path.join(root, "replica.raw"), "wb").write(rep)
    json.dump({"seeded": {"boot_id": dev.boot_id, "time": 1}}, open(os.path.join(root, "manifest.json"), "w"))
    d = rkcdpd.Daemon(conf, dev, clock=Clock())
    d.start()
    snaps, pending = {}, b""
    pending = run_until_quiet(d, dev, snaps, pending, 200)
    assert not d.work and d.points, "drain did not finish"
    jbytes = sum(os.path.getsize(p) for p in J.segments(root))
    for _ in range(40):                             # keep going: points stay exact
        workload(dev, rnd, rnd.randint(0, 10))
        pending = run_until_quiet(d, dev, snaps, pending, 3)
    run_until_quiet(d, dev, snaps, pending, 60)
    verify(root, snaps)
    # journal at protected = the copy window (ring records + drained chunks of
    # the same writes), never the backlog from before the copy
    assert jbytes <= 2 * written + (1 << 20), "journal %d for %d written during copy" % (jbytes, written)
    assert jbytes < backlog / 2, "journal %d ~ backlog %d" % (jbytes, backlog)
    return backlog, written, jbytes


if __name__ == "__main__":
    for seed in range(3):
        for cap in (64 << 20, 1 << 20):
            bl, wr, jb = ring_backlog_not_journaled(seed, cap)
            print("ok backlog seed=%d ring=%dK backlog=%dK during-copy=%dK journal=%dK"
                  % (seed, cap >> 10, bl >> 10, wr >> 10, jb >> 10))
