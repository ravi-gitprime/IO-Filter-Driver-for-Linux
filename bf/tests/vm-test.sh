#!/bin/bash
# End-to-end test of kvmdr-bf inside a throwaway VM (virtme-ng).
# Thin LV with ext4 mounted; attach live; write; lvchange --refresh;
# write; lvextend + resize2fs; write; thin snapshot; write; umount;
# rebuild from base copy + captured stream; byte-compare with the LV.
set -u
export LVM_SUPPRESS_FD_WARNINGS=1
R=/home/claude/io-filter-driver-for-linux
T=/tmp/kbf
step() { echo; echo "=== $*"; }
rm -rf $T; mkdir -p $T/delta && cd $T
modprobe dm-thin-pool || exit 1
truncate -s 600M $T/pv.img
LOOP=$(losetup -f --show $T/pv.img)
pvcreate -q $LOOP && vgcreate -q tvg $LOOP
lvcreate -q -L 400M -T tvg/pool
lvcreate -q -V 256M -T tvg/pool -n ct
mkfs.ext4 -q /dev/tvg/ct
mkdir -p /mnt/t && mount /dev/tvg/ct /mnt/t
dd if=/dev/urandom of=/mnt/t/before bs=1M count=10 conv=fsync status=none

step attach
insmod $R/bf/kvmdr-bf.ko || exit 1
RING=${RING:-32}
NODE=$(python3 $R/bf/kbfctl.py attach /dev/tvg/ct $RING) || exit 1
echo "node $NODE"
dmsetup table tvg-ct
python3 $R/bf/tests/reader.py /home/claude/agent $NODE /dev/tvg/ct $T/delta/1 & RD=$!
while [ ! -e $T/delta/1.ready ]; do sleep 0.5; done

step base copy after attach
dd if=/dev/tvg/ct of=$T/base.raw bs=4M status=none conv=sparse

step write 1
dd if=/dev/urandom of=/mnt/t/f1 bs=1M count=20 conv=fsync status=none

step lvchange --refresh
lvchange --refresh tvg/ct
dmsetup table tvg-ct
dd if=/dev/urandom of=/mnt/t/f2 bs=1M count=20 conv=fsync status=none

step lvextend + resize2fs
lvextend -q -L +64M tvg/ct
resize2fs /dev/tvg/ct 2>&1 | tail -1
dd if=/dev/urandom of=/mnt/t/f3 bs=1M count=30 conv=fsync status=none

step thin snapshot
lvcreate -q -s -n snap tvg/ct
dd if=/dev/urandom of=/mnt/t/f4 bs=1M count=10 conv=fsync status=none
rm -f /mnt/t/before
sync

step umount and drain
umount /mnt/t
sleep 2
kill -TERM $RD; wait $RD
python3 $R/bf/kbfctl.py detach ${NODE#/dev/kvmdrbf}
rmmod kvmdr-bf && echo "rmmod ok"
dmesg | grep kvmdr-bf

step verify
python3 $R/bf/tests/verify.py /home/claude/agent $T/base.raw /dev/tvg/ct $T/delta
e2fsck -fn /dev/tvg/ct >/dev/null 2>&1 && echo "source fsck clean"
