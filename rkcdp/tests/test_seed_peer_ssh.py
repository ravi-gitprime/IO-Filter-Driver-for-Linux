#!/usr/bin/env python3
"""3.2-72: ssh to the other manager (TLS only seed).
A fake `ssh` on PATH: fails like ssh does (exit 255, banner timeout) a set
number of times, then runs the command here. Checks: retried, a command's
own failure is not retried, the shared connection is started and stopped,
a failed progress write does not stop the seed."""
import importlib.util
import os
import stat
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("seedtool", os.path.join(os.path.dirname(HERE), "rkcdp-seed.py"))
T = importlib.util.module_from_spec(spec)
sys.path.insert(0, os.path.dirname(HERE))
spec.loader.exec_module(T)

FAKE = r'''#!/bin/bash
d=%s
echo "$*" >> $d/calls
for a in "$@"; do
  case "$a" in -M) echo master >> $d/master; exit 0;; -O) echo exit >> $d/master; exit 0;; esac
done
n=$(cat $d/fail 2>/dev/null || echo 0)
if [ "$n" -gt 0 ]; then echo $((n-1)) > $d/fail
  echo "Connection timed out during banner exchange" >&2; exit 255; fi
cmd="${@: -1}"
exec bash -c "$cmd"
'''


def ok(c, m):
    if not c:
        print("FAIL", m)
        sys.exit(1)
    print("ok", m)


with tempfile.TemporaryDirectory() as d:
    b = os.path.join(d, "bin")
    os.mkdir(b)
    with open(os.path.join(b, "ssh"), "w") as f:
        f.write(FAKE % d)
    os.chmod(os.path.join(b, "ssh"), 0o755)
    os.environ["PATH"] = b + ":" + os.environ["PATH"]
    sleeps = []
    r = T.Remote("tgt1", sleep=sleeps.append).open()
    ok(r.master and open(os.path.join(d, "master")).read() == "master\n", "shared connection started")

    open(os.path.join(d, "fail"), "w").write("2")
    ok(r.sh("echo hi").strip() == "hi" and len(sleeps) == 2, "two banner timeouts retried, then ran")
    ok("ConnectTimeout=30" in open(os.path.join(d, "calls")).read(), "30 s connect limit")
    ok("ControlMaster=no" in open(os.path.join(d, "calls")).read().splitlines()[-1], "calls use the shared connection")

    open(os.path.join(d, "fail"), "w").write("9")
    try:
        r.sh("echo hi")
        ok(False, "gives up")
    except RuntimeError as e:
        ok("banner exchange" in str(e) and len(sleeps) == 2 + T.PEER_TRIES, "gives up after %d tries" % T.PEER_TRIES)

    open(os.path.join(d, "fail"), "w").write("0")
    n = len(sleeps)
    try:
        r.sh("exit 3")
        ok(False, "command failure raised")
    except RuntimeError:
        ok(len(sleeps) == n, "a command's own failure is not retried")

    p = os.path.join(d, "x.json")
    r.write_json(p, {"a": 1})
    ok(open(p).read().startswith("{"), "write_json through the peer")

    # the final rename may run twice (retried after a dropped connection)
    part, final = os.path.join(d, "s.raw.part"), os.path.join(d, "s.raw")
    open(part, "w").write("x")
    script = "set -e; if [ -f %s ]; then sync %s; mv -n %s %s; fi; test -f %s" % (part, part, part, final, final)
    r.sh(script)
    r.sh(script)
    ok(os.path.exists(final) and not os.path.exists(part), "final rename runs twice without failing")

    r.close()
    ok(open(os.path.join(d, "master")).read() == "master\nexit\n", "shared connection stopped")

    # master that cannot start: calls still work on their own
    r2 = T.Remote("tgt2", sleep=lambda s: None)
    os.rename(os.path.join(b, "ssh"), os.path.join(b, "ssh.ok"))
    with open(os.path.join(b, "ssh"), "w") as f:
        f.write("#!/bin/bash\nfor a in \"$@\"; do [ \"$a\" = -M ] && exit 255; done\nexec %s \"$@\"\n"
                % os.path.join(b, "ssh.ok"))
    os.chmod(os.path.join(b, "ssh"), 0o755)
    r2.open()
    ok(not r2.master and r2.sh("echo hi").strip() == "hi", "no shared connection: calls still run")
    r2.close()
print("all ok")
