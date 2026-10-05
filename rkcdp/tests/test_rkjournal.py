"""Model-checked tests: every checkpoint must read back exactly as the disk was."""
import os, random, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import rkjournal as J

SIZE = 8 << 20

def setup(tmp):
    with open(os.path.join(tmp, "base.raw"), "wb") as f:
        f.truncate(SIZE)
    J.write_meta(tmp, {"folded_seq": 0, "time": 1000.0})

def run(seed, seg_bytes=64 << 10, n=3000):
    rnd = random.Random(seed)
    tmp = tempfile.mkdtemp()
    setup(tmp)
    disk = bytearray(SIZE)
    snaps = {0: bytes(disk)}
    w = J.Writer(tmp, seg_bytes=seg_bytes)
    seq, t = 0, 1000.0
    for _ in range(n):
        seq += 1; t += 0.01
        if rnd.random() < 0.03:
            w.checkpoint(seq, t); snaps[seq] = bytes(disk)
        elif rnd.random() < 0.05:
            ln = rnd.randint(1, 1 << 20); off = rnd.randrange(0, SIZE - ln)
            w.zero(seq, t, off, ln); disk[off:off + ln] = bytes(ln)
        else:
            ln = rnd.choice([512, 4096, 65536, rnd.randint(1, 200000)])
            off = rnd.randrange(0, SIZE - ln)
            data = rnd.randbytes(ln)
            w.write(seq, t, off, data); disk[off:off + ln] = data
    w.close()
    return tmp, snaps

def check_all(tmp, snaps):
    pts = J.checkpoints(tmp)
    assert pts, "no points"
    for s, _ in pts:
        v = J.PointView(tmp, s)
        assert v.read(0, SIZE) == snaps[s], "point %d differs" % s
        # random partial reads too
        r = random.Random(s)
        for _ in range(20):
            o = r.randrange(0, SIZE); l = r.randrange(1, 300000)
            assert v.read(o, l) == snaps[s][o:o + l][:SIZE - o]
        v.close()
    return pts

def test_points():
    for seed in range(5):
        tmp, snaps = run(seed)
        check_all(tmp, snaps)

def test_fold_keeps_later_points():
    tmp, snaps = run(11)
    pts = J.checkpoints(tmp)
    mid = pts[len(pts) // 2][0]
    nsegs = len(J.segments(tmp))
    J.fold(tmp, mid)
    assert len(J.segments(tmp)) < nsegs, "fold freed nothing"
    left = check_all(tmp, snaps)
    assert left[0][0] == mid
    assert open(os.path.join(tmp, "base.raw"), "rb").read() == snaps[mid]

def test_fold_crash_is_idempotent():
    tmp, snaps = run(12)
    pts = J.checkpoints(tmp)
    mid = pts[len(pts) // 2][0]
    # crash after base writes, before meta: simulate by folding then restoring old meta
    meta = J.read_meta(tmp)
    segs_before = J.segments(tmp)
    import shutil
    keep = tempfile.mkdtemp()
    for p in segs_before:
        shutil.copy(p, keep)
    J.fold(tmp, mid)
    # restore segments + old meta = base advanced but meta/segments not
    for p in os.listdir(keep):
        shutil.copy(os.path.join(keep, p), J.seg_dir(tmp))
    J.write_meta(tmp, dict(meta, folding_to=mid))   # crashed mid-fold
    left = check_all(tmp, snaps)   # points from mid on still exact
    assert left[0][0] == mid, "points below an interrupted fold must be hidden"
    J.fold(tmp, mid)               # redo
    check_all(tmp, snaps)

def test_torn_tail():
    tmp, snaps = run(13)
    last = J.segments(tmp)[-1]
    with open(last, "ab") as f:
        f.write(b"RKJ1\x01garbage")
    check_all(tmp, snaps)          # torn tail ignored, all points intact
    w = J.Writer(tmp)              # cuts the torn tail, resumes after it
    seq = w.last_seq
    disk = bytearray(open(os.path.join(tmp, "base.raw"), "rb").read())
    for r in J.iter_records(tmp, with_data=True):   # every write, incl. after the last point
        if r[0] == J.W:
            disk[r[3]:r[3] + r[4]] = r[7]
        elif r[0] == J.Z:
            disk[r[3]:r[3] + r[4]] = bytes(r[4])
    w.write(seq + 1, 9e9, 4096, b"x" * 8192); disk[4096:12288] = b"x" * 8192
    w.checkpoint(seq + 2, 9e9 + 1); snaps[seq + 2] = bytes(disk)
    w.close()
    assert J.checkpoints(tmp)[-1][0] == seq + 2, "new records lost behind torn tail"
    check_all(tmp, snaps)

def test_retain():
    tmp, snaps = run(14)
    pts = J.checkpoints(tmp)
    J.retain(tmp, window_sec=5, now=pts[-1][1])
    left = check_all(tmp, snaps)
    assert all(t >= pts[-1][1] - 5 - 1 for _, t in left[1:])

if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn(); print("ok", name)
