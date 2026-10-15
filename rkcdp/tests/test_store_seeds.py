"""rkcdp-store on seed-only nodes, with the real ext4 flags: a complete seed is
immutable at once (root cannot alter, truncate, rename or delete it); a .part
being written is left alone; the newest 2 seeds are kept and an older one is
removed only after the newer ones are locked; an abandoned .part goes after
6 h; release unlocks so the dir can be removed. Run as root on ext4/xfs."""
import importlib.util
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import rkseed as K  # noqa: E402
spec = importlib.util.spec_from_file_location("store", os.path.join(os.path.dirname(__file__), "..", "rkcdp-store.py"))
S = importlib.util.module_from_spec(spec)
spec.loader.exec_module(S)

root = tempfile.mkdtemp(dir="/home/claude")         # ext4 here
node = os.path.join(root, "src12")
os.makedirs(node)


def denied(fn):
    try:
        fn()
        return False
    except PermissionError:
        return True


def seed(t, content=b"x"):
    raw = os.path.join(node, "seed-%d.raw" % t)
    with open(raw + ".part", "wb") as f:
        f.write(content * 4096)
    K.write_json(os.path.join(node, "seed-%d.json" % t), {"time": t})
    os.rename(raw + ".part", raw)
    return raw


try:
    K.write_json(os.path.join(node, "seed.json"), {"phase": "copy"})
    with open(os.path.join(node, "seed-100.raw.part"), "wb") as f:
        f.write(b"in progress")
    assert [os.path.basename(d) for d in S.node_dirs(root)] == ["src12"]
    S.run(root, 86400, once=True)
    part = os.path.join(node, "seed-100.raw.part")
    assert os.path.exists(part) and not S.immutable(part), "a .part must stay writable"

    a = seed(1000, b"a")
    S.run(root, 86400, once=True)
    assert S.immutable(a) and S.immutable(a[:-4] + ".json")
    assert denied(lambda: open(a, "r+b").write(b"evil"))
    assert denied(lambda: os.truncate(a, 0))
    assert denied(lambda: os.unlink(a))
    assert denied(lambda: os.rename(a, a + ".x"))
    assert denied(lambda: os.unlink(a[:-4] + ".json"))
    assert open(a, "rb").read() == b"a" * 4096

    b = seed(2000, b"b")
    c = seed(3000, b"c")
    # c not locked yet: the old seed a must survive this pass's retention
    # check only if a newer one is unlocked; run once locks b, c and then drops a
    S.run(root, 86400, once=True)
    names = sorted(n for n in os.listdir(node) if n.startswith("seed-") and not n.endswith(".part"))
    assert names == ["seed-2000.json", "seed-2000.raw", "seed-3000.json", "seed-3000.raw"], names
    assert S.immutable(b) and S.immutable(c)

    # retention never drops below 2 locked seeds: an unlockable newest blocks it
    d = seed(4000, b"d")
    real = S.set_flag
    S.set_flag = lambda p, f, on: (False if p == d and on else real(p, f, on))
    import time; S.lock_seeds(node, time.time())
    S.set_flag = real
    assert os.path.exists(b), "old seed removed while a newer one was unlocked"
    S.run(root, 86400, once=True)
    assert not os.path.exists(b) and S.immutable(c) and S.immutable(d)

    # abandoned .part removed after 6 h, not before
    os.utime(part, (0, 0))
    S.run(root, 86400, once=True)
    assert not os.path.exists(part)
    hb = K.load_json(os.path.join(node, "store.json"))
    assert [x["file"] for x in hb["seeds"]] == ["seed-3000.raw", "seed-4000.raw"] and all(x["locked"] for x in hb["seeds"])

    assert S.check(root) == 0
    S.release(root, "src12")
    shutil.rmtree(node)
    assert not os.path.exists(node)
    print("ok seeds locked at once, .part untouched, newest 2 kept, never fewer than 2 locked, "
          "abandoned .part removed, release lets the dir go")
finally:
    for dp, _dn, fn in os.walk(root):
        for f in fn:
            try:
                S.set_flag(os.path.join(dp, f), S.FS_IMMUTABLE_FL, False)
            except OSError:
                pass
    shutil.rmtree(root, ignore_errors=True)
