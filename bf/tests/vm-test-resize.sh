#!/bin/bash
# Resize regression: grow the LV while attached, write past the OLD end with
# nobody draining a tiny ring (forces overflow there), then drain, rebuild
# from base + delta and byte-compare. Fails if the bitmap did not grow.
set -u
export LVM_SUPPRESS_FD_WARNINGS=1
R=/home/claude/io-filter-driver-for-linux
T=/tmp/kbfr
step() { echo; echo "=== $*"; }
rm -rf $T; mkdir -p $T/delta && cd $T
modprobe dm-thin-pool || exit 1
truncate -s 400M $T/pv.img
LOOP=$(losetup -f --show $T/pv.img)
pvcreate -q $LOOP && vgcreate -q rvg $LOOP
lvcreate -q -L 300M -T rvg/pool
lvcreate -q -V 64M -T rvg/pool -n raw
dd if=/dev/urandom of=/dev/rvg/raw bs=1M count=64 oflag=direct status=none

step attach with 4 MiB ring
insmod $R/bf/kvmdr-bf.ko || exit 1
NODE=$(python3 $R/bf/kbfctl.py attach /dev/rvg/raw 4) || exit 1
dd if=/dev/rvg/raw of=$T/base.raw bs=4M status=none

step grow 64 MiB -> 160 MiB
lvextend -q -L 160M rvg/raw

step write 80 MiB past the old end and 8 MiB before it, nobody draining
dd if=/dev/urandom of=/dev/rvg/raw bs=1M seek=70 count=80 oflag=direct status=none
dd if=/dev/urandom of=/dev/rvg/raw bs=1M seek=10 count=8 oflag=direct status=none
python3 -c "import sys,os; sys.path.insert(0,'/home/claude/agent'); import lxc_cdp as L; s=L.cdp_status(os.open('$NODE', os.O_RDONLY)); print('status: dev_sectors=%d bitmap_bits=%d overflows=%d flags=%d' % (s['dev_sectors'], s['bitmap_bits'], s['overflows'], s['flags']))"

step drain
python3 $R/bf/tests/reader.py /home/claude/agent $NODE /dev/rvg/raw $T/delta/1 & RD=$!
while [ ! -e $T/delta/1.ready ]; do sleep 0.5; done
sleep 5
kill -TERM $RD; wait $RD
python3 $R/bf/kbfctl.py detach ${NODE#/dev/kvmdrbf}
rmmod kvmdr-bf && echo "rmmod ok"
dmesg | grep kvmdr-bf

step verify
python3 $R/bf/tests/verify.py /home/claude/agent $T/base.raw /dev/rvg/raw $T/delta
