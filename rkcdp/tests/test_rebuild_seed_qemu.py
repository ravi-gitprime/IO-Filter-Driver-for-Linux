"""Real QEMU streams a whole seed from rkpit.serve_seed over NBD (block-stream,
the job rkcdp-rebuild runs for a seed-only node); the result must be
byte-identical to the seed file, holes included. Stock QEMU has no
alloc-track, so a qcow2 overlay plays its part here."""
import json, os, random, socket, subprocess, sys, tempfile, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import rkpit

SIZE = 64 << 20
tmp = tempfile.mkdtemp(); node = os.path.join(tmp, "src12"); os.makedirs(node)
seed = os.path.join(node, "seed-1000.raw")
rnd = random.Random(3)
with open(seed, "wb") as fh:
    fh.truncate(SIZE)
    for _ in range(300):
        off = rnd.randrange(0, SIZE - 65536) // 512 * 512
        fh.seek(off); fh.write(rnd.randbytes(rnd.choice([4096, 65536])))
want = open(seed, "rb").read()

stop = threading.Event(); port = {}; ready = threading.Event()
threading.Thread(target=rkpit.serve_seed, daemon=True,
                 args=(seed, "src12", "127.0.0.1", 0, lambda p: (port.update(p=p), ready.set()), stop)).start()
ready.wait(30)
ov = os.path.join(tmp, "ov.qcow2")
subprocess.run(["qemu-img", "create", "-q", "-f", "qcow2", "-F", "raw",
                "-b", "nbd://127.0.0.1:%d/src12" % port["p"], ov], check=True)
qmp = os.path.join(tmp, "qmp.sock")
q = subprocess.Popen(["qemu-system-x86_64", "-nodefaults", "-display", "none", "-S", "-machine", "accel=tcg",
                      "-qmp", "unix:%s,server=on,wait=off" % qmp,
                      "-blockdev", "driver=qcow2,node-name=disk,file.driver=file,file.filename=%s" % ov,
                      "-device", "virtio-blk-pci,drive=disk,id=vd0"])
for _ in range(100):
    if os.path.exists(qmp): break
    time.sleep(0.1)
s = socket.socket(socket.AF_UNIX); s.connect(qmp); f = s.makefile("rw")
def cmd(c, a=None):
    f.write(json.dumps({"execute": c, **({"arguments": a} if a else {})}) + "\n"); f.flush()
    while True:
        r = json.loads(f.readline())
        if "return" in r or "error" in r: return r
f.readline(); cmd("qmp_capabilities")
r = cmd("block-stream", {"job-id": "rk", "device": "disk"}); assert "error" not in r, r
t0 = time.time(); seen = []
while True:
    jobs = cmd("query-block-jobs")["return"]
    if not jobs: break
    seen.append(jobs[0]["offset"] * 100 // max(jobs[0]["len"], 1))
    time.sleep(0.2)
print("stream done in %.1fs, progress samples %s" % (time.time() - t0, sorted(set(seen))[:8]))
nodes = cmd("query-named-block-nodes")["return"]
assert not any((n.get("backing_file") or "").startswith("nbd") for n in nodes if n.get("node-name") == "disk"), "backing still attached"
cmd("quit"); q.wait(10); stop.set()
out = os.path.join(tmp, "out.raw")
subprocess.run(["qemu-img", "convert", "-f", "qcow2", "-O", "raw", ov, out], check=True)
info = json.loads(subprocess.run(["qemu-img", "info", "--output=json", ov], capture_output=True, text=True).stdout)
assert "backing-filename" not in info, "overlay still has a backing file after stream"
assert open(out, "rb").read() == want, "streamed disk differs from the seed"
print("ok: QEMU block-stream pulled the seed (64 MiB) over NBD; result byte-identical, backing gone")
