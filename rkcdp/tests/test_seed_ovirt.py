#!/usr/bin/env python3
"""rkcdp-seed on oVirt / RHV / OLVM: find the VM by its libvirt uuid, read
the boot disk from the domain XML, send QMP through virsh, and seed a disk
that QEMU knows by libvirt's names (node libvirt-1-storage, device
ua-<disk id>) - against a real QEMU. The seed file is owned by the VM's
QEMU process (uid:gid), 0660."""
import importlib.util
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
spec = importlib.util.spec_from_file_location("seedtool", os.path.join(os.path.dirname(HERE), "rkcdp-seed.py"))
T = importlib.util.module_from_spec(spec)
spec.loader.exec_module(T)

UUID = "3ded769c-4360-45c1-a355-0a42b3ae40f3"
DISK = "ua-affe8c2e-52ed-4a5d-b522-2e5a1da2de27"
n = 0


def ok(c, m):
    global n
    print(("  ok   " if c else "  FAIL ") + m)
    assert c, m
    n += 1


# src32's domain XML (oVirt 4.5 on EL9), trimmed to what the seed reads
XML = """<domain type='kvm' id='4'>
  <name>src32</name>
  <uuid>%s</uuid>
  <memory unit='KiB'>4194304</memory>
  <vcpu placement='static' current='2'>16</vcpu>
  <os firmware='efi'>
    <type arch='x86_64' machine='pc-q35-rhel9.6.0'>hvm</type>
    <loader readonly='yes' secure='no' type='pflash'>/usr/share/OVMF/OVMF_CODE.secboot.fd</loader>
  </os>
  <devices>
    <disk type='file' device='cdrom'>
      <source startupPolicy='optional'/>
      <target dev='sdc' bus='sata'/>
      <alias name='ua-045fd30c-590e-4252-9de2-c05b558e084f'/>
    </disk>
    <disk type='file' device='disk' snapshot='no'>
      <source file='/rhev/data-center/mnt/source:_home_storage/4a05/images/affe8c2e/c29e' index='1'/>
      <target dev='vda' bus='virtio'/>
      <boot order='1'/>
      <alias name='%s'/>
    </disk>
    <interface type='bridge'>
      <mac address='56:6F:5E:F2:00:02'/>
      <source bridge='ovirtmgmt'/>
      <model type='virtio'/>
    </interface>
  </devices>
</domain>""" % (UUID, DISK)

print("1. find the VM by uuid on an oVirt host")
seen = []


def fake_ssh(host, script, timeout=60):
    seen.append((host, script))
    out = "OVIRT:%s\n" % UUID if host == "192.168.1.111" else ""
    return subprocess.CompletedProcess([], 0, out, "")


T.ssh = fake_ssh
ok(T.find_vm([{"ip": "192.168.1.190"}, {"ip": "192.168.1.111"}], UUID) == ("192.168.1.111", UUID),
   "uuid found on the oVirt host")
ok("virsh -r list --uuid" in seen[0][1] and "/etc/pve" in seen[0][1], "one script serves both platforms")
ok(T.is_ovirt(UUID) and not T.is_ovirt(101), "uuid = oVirt, number = Proxmox")

print("2. boot disk + VM details from the domain XML")
dom, key = T.vm_config_ovirt(XML, UUID, "192.168.1.111")
ok(key == DISK, "boot disk is the <boot order=1> disk, not the cdrom")
s = T.vm_summary(dom, key)
ok(s["platform"] == "ovirt" and s["vm_id"] == UUID, "platform + VM id recorded for the rebuild")
ok(s["mem_mb"] == 4096 and s["cpus"] == 2, "memory MiB, running vCPUs (current=), not the hotplug max")
ok(s["macs"] == {"net0": "56:6f:5e:f2:00:02"} and s["bridge"] == "ovirtmgmt", "MAC + network")
ok(s["firmware"] == "efi" and s["machine"] == "pc-q35-rhel9.6.0", "UEFI + machine type")
ok(s["volume"].startswith("/rhev/data-center/") and s["name"] == "src32", "volume + name")
nob = XML.replace("<boot order='1'/>", "").replace(
    "<disk type='file' device='cdrom'>", "<disk type='file' device='cdrom' x='1'>")
ok(T.vm_config_ovirt(nob)[1] == DISK, "no boot order: first real disk")
try:
    T.vm_config_ovirt("<domain><devices/></domain>", UUID, "h")
    ok(False, "no disk")
except RuntimeError as e:
    ok("boot disk" in str(e), "no disk -> clear error")

print("3. QMP through virsh")
sent = []


def fake_host_sh(host, script, timeout=120):
    sent.append(script)
    q = json.loads(script.split(" ", 4)[-1].split(" ", 1)[1].strip("'"))
    if q["execute"] == "query-jobs":
        return '{"return":[],"id":"libvirt-1"}\n'
    if q["execute"] == "job-dismiss":
        return '{"return":{},"id":"libvirt-2"}\n'
    return '{"id":"libvirt-3","error":{"class":"GenericError","desc":"nope"}}\n'


T.host_sh = fake_host_sh
m = T.monitor("192.168.1.111", UUID)
ok(isinstance(m, T.VirshMonitor), "oVirt VM -> virsh monitor")
ok(m("query-jobs") == [] and "virsh -c qemu:///system qemu-monitor-command %s " % UUID in sent[0],
   "command sent to the domain by uuid")
ok(m("job-dismiss", id="rkcdp-seed") == {} and '"arguments": {"id": "rkcdp-seed"}' in sent[1], "arguments passed")
try:
    m("blockdev-del", **{"node-name": "x"})
    ok(False, "error")
except RuntimeError as e:
    ok("nope" in str(e), "QMP error raised")
ok(isinstance(T.monitor("h", 101), T.HostMonitor), "Proxmox VM -> Proxmox monitor")
T.host_sh = lambda h, s, timeout=30: (sent.append(s) or "  107   107\n")
ok(T.qemu_owner("192.168.1.111", UUID) == "107:107" and "-uuid %s" % UUID in sent[-1], "owner = the VM's QEMU uid:gid")
T.host_sh = lambda h, s, timeout=30: ""
try:
    T.qemu_owner("192.168.1.111", UUID)
    ok(False, "no qemu")
except RuntimeError as e:
    ok("QEMU process" in str(e), "no QEMU process -> clear error")


print("4. real QEMU with libvirt's node and device names")


class QMP:
    def __init__(self, path):
        self.s = socket.socket(socket.AF_UNIX)
        self.s.connect(path)
        self.f = self.s.makefile("rw")
        self._read()
        self("qmp_capabilities")

    def _read(self):
        while True:
            r = json.loads(self.f.readline())
            if "event" not in r:
                return r

    def __call__(self, cmd, **args):
        self.f.write(json.dumps({"execute": cmd, "arguments": args}) + "\n")
        self.f.flush()
        r = self._read()
        if "error" in r:
            raise RuntimeError("%s: %s" % (cmd, r["error"]))
        return r.get("return")


SIZE = 64 << 20
tmp = tempfile.mkdtemp()
src = os.path.join(tmp, "disk.raw")
rnd = random.Random(3)
with open(src, "wb") as f:
    for i in range(SIZE >> 20):
        f.write(rnd.randbytes(1 << 20) if i % 3 == 0 else bytes(1 << 20))
sock = os.path.join(tmp, "qmp.sock")
q = subprocess.Popen(["qemu-system-x86_64", "-machine", "q35", "-nodefaults", "-display", "none", "-S",
                      "-qmp", "unix:%s,server=on,wait=off" % sock,
                      "-blockdev", "driver=file,filename=%s,node-name=libvirt-1-storage,cache.direct=on" % src,
                      "-device", "virtio-blk-pci,drive=libvirt-1-storage,id=%s" % DISK])
for _ in range(100):
    if os.path.exists(sock):
        break
    time.sleep(0.05)
try:
    mon = QMP(sock)
    ok(T.source_node(mon, DISK) == "libvirt-1-storage", "boot disk node found by ua-<disk id>")
    nd = os.path.join(tmp, "store", "src32")
    os.makedirs(nd)
    sh = lambda s: subprocess.run(["bash", "-c", s], check=True, capture_output=True)  # noqa: E731
    final, _t = T.take_seed(nd, mon, sh, DISK, SIZE, {"node": "src32"}, lambda *a, **k: None,
                            poll=0.05, owner="107:107")
    st = os.stat(final)
    ok(open(final, "rb").read() == open(src, "rb").read(), "seed == disk")
    ok((st.st_uid, st.st_gid, st.st_mode & 0o777) == (107, 107, 0o660), "seed file owned by QEMU's uid:gid, 0660")
    ok(not [x for x in os.listdir(nd) if x.endswith(".part")], "no .part left")
finally:
    q.kill()
    q.wait()
    shutil.rmtree(tmp, ignore_errors=True)

print("%d/%d passed" % (n, n))
