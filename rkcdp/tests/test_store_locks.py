"""rkcdp-store: with the real ext4 flags, an attacker with root (here: this
test, playing ransomware on the managers) cannot erase or alter any locked
point; rkcdpd keeps journaling; retention still folds; every surviving point
reads back exact. Run as root on ext4/xfs."""
import importlib.util, os, random, shutil, sys, tempfile, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import rkjournal as J
spec = importlib.util.spec_from_file_location("store", os.path.join(os.path.dirname(__file__), "..", "rkcdp-store.py"))
S = importlib.util.module_from_spec(spec); spec.loader.exec_module(S)

SIZE = 8 << 20
root = tempfile.mkdtemp(dir="/home/claude")         # ext4 here; /tmp may not be
node = os.path.join(root, "tgt11"); os.makedirs(node)
open(os.path.join(node, "base.raw"), "wb").truncate(SIZE)
J.write_meta(node, {"folded_seq": 0, "time": 1000.0})

class Clock:
    t = 1000.0
    def __call__(self): return self.t
clk = Clock()
w = J.Writer(node, seg_bytes=1 << 30, seg_sec=30, clock=clk)
rnd = random.Random(5); disk = bytearray(SIZE); snaps = {0: bytes(disk)}; seq = 0
def work(n):
    global seq
    for _ in range(n):
        seq += 1; clk.t += 1
        if seq % 10 == 0:
            w.checkpoint(seq, clk.t); snaps[seq] = bytes(disk); continue
        ln = rnd.choice([4096, 65536]); off = rnd.randrange(0, SIZE - ln)
        d = rnd.randbytes(ln); w.write(seq, clk.t, off, d); disk[off:off + ln] = d
def verify():
    pts = J.checkpoints(node)
    for s, _ in pts:
        v = J.PointView(node, s); assert v.read(0, SIZE) == snaps[s], "point %d differs" % s; v.close()
    return pts
def denied(fn):
    try:
        fn(); return False
    except PermissionError:
        return True

work(200)                                   # ~7 segments (30 s roll, 1 s/record)
S.run(root, window_sec=10 ** 9, once=True, clock=clk)
assert S.check(root) == 0, "not fully locked"
segs = J.segments(node); closed = segs[:-1]
print("locked: %d closed segments + base; open segment %s" % (len(closed), os.path.basename(segs[-1])))

# --- the attack: root tries to destroy history
assert denied(lambda: os.remove(closed[0])),                      "deleted a locked segment"
assert denied(lambda: os.rename(closed[1], closed[1] + ".x")),    "renamed a locked segment"
assert denied(lambda: open(closed[2], "r+b").write(b"\0" * 64)),  "overwrote a locked segment"
assert denied(lambda: os.truncate(closed[2], 0)),                 "truncated a locked segment"
assert denied(lambda: open(os.path.join(node, "base.raw"), "r+b").write(b"X")), "overwrote base.raw"
assert denied(lambda: os.remove(os.path.join(node, "base.raw"))), "deleted base.raw"
assert denied(lambda: os.replace(os.path.join(node, "base.raw"), os.path.join(node, "base.meta"))), "replaced base.meta"
assert denied(lambda: shutil.rmtree(J.seg_dir(node))),            "removed journal/"
assert denied(lambda: os.rename(J.seg_dir(node), node + "/j2")),  "renamed journal/"
assert denied(lambda: os.chmod(closed[0], 0)),                    "chmod'ed a locked segment"
# junk planted: between real segments, and under the NEXT segment's name
open(os.path.join(J.seg_dir(node), "seg-%020d.jnl" % 3), "wb").write(os.urandom(4096))
open(os.path.join(J.seg_dir(node), "seg-%020d.jnl" % (seq + 1)), "wb").write(os.urandom(4096))
print("attack refused: delete, rename, overwrite, truncate, chmod, rmtree; junk planted x2")

# rkcdpd keeps going (its open segment may get locked because junk is 'newer')
S.run(root, window_sec=10 ** 9, once=True, clock=clk)
work(150)
S.run(root, window_sec=10 ** 9, once=True, clock=clk)
pts = verify()
print("journaling continued: %d points, all exact, junk skipped" % len(pts))

# retention still works, and only through the store
clk.t += 0
before = len(J.segments(node))
target = S.fold_locked(node, window_sec=60, now=clk.t)
assert target, "store did not fold"
assert S.check(root) == 0, "not relocked after fold"
pts = verify()
assert pts[0][0] == target and len(J.segments(node)) < before
print("store folded to seq %d, relocked; %d points left, all exact" % (target, len(pts)))
# a lease (recovery in progress) blocks the fold
J.lease(node, "test", clk.t)
assert S.fold_locked(node, window_sec=1, now=clk.t) is None, "folded under a lease"
print("lease blocks fold")

# a fold that crashes half way: the stage stays locked against the node, and
# the store finishes the same fold later (deltas must not be applied twice)
clk.t += J.LEASE_SEC + 1
work(150)
S.run(root, window_sec=10 ** 9, once=True, clock=clk)
real_fold = J.fold
J.fold = lambda d, t, progress=None: real_fold(d, t, _stop="base")
target = S.fold_locked(node, window_sec=60, now=clk.t)
J.fold = real_fold
stage = os.path.join(node, J.STAGE)
assert os.path.exists(stage) and J.read_meta(node).get("folding_to") == target
assert S.check(root) == 0, "not relocked after a crashed fold"
assert denied(lambda: open(stage, "r+b").write(b"X")), "overwrote the fold stage"
assert denied(lambda: os.remove(stage)), "deleted the fold stage"
verify()
t2 = S.fold_locked(node, window_sec=60, now=clk.t)
assert t2 == target and not os.path.exists(stage), "store did not finish the fold"
assert S.check(root) == 0
pts = verify()
assert pts[0][0] == target
print("crashed fold: stage locked, store finished it; %d points, all exact" % len(pts))
S.release(root, "tgt11"); w.close(); shutil.rmtree(root)
print("ok")
