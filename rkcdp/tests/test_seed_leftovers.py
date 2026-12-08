#!/usr/bin/env python3
"""3.2-75: a new seed first clears what an earlier one of the same node left:
its .part and metadata without a seed. Seeds and their metadata stay."""
import importlib.util, os, sys, tempfile
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
spec = importlib.util.spec_from_file_location("seedtool", os.path.join(os.path.dirname(HERE), "rkcdp-seed.py"))
T = importlib.util.module_from_spec(spec); spec.loader.exec_module(T)
d = tempfile.mkdtemp()
for f in ["seed-1.raw", "seed-1.json", "seed-2.raw.part", "seed-2.json", "seed-3.json", "seed.json", "store.json"]:
    open(os.path.join(d, f), "w").close()
T.local_sh(T.clear_leftovers_script(d))
left = sorted(os.listdir(d))
assert left == ["seed-1.json", "seed-1.raw", "seed.json", "store.json"], left
T.local_sh(T.clear_leftovers_script(os.path.join(d, "missing")))
src = open(os.path.join(os.path.dirname(HERE), "rkcdp-seed.py")).read()
assert "(remote.sh if remote else local_sh)(clear_leftovers_script(nd)" in src
print("ok leftovers of an earlier seed cleared at start; seeds kept; no node dir is fine")
