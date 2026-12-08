#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""
rkcdp-seed - take a point-in-time seed of this manager's disk, copied by its host.

Runs on the manager itself (pairing stage seed_mgr_<node>, the Manager
Recovery "New seed" button, or by hand):

  1. find which host runs this VM (our SMBIOS uuid, across
     /opt/kvmdr/hypervisors.json) and its boot disk. Proxmox VE: the VM whose
     smbios1 uuid is ours. oVirt / RHV / OLVM: the libvirt domain whose uuid
     is ours (oVirt gives a VM's SMBIOS the VM id)
  2. on that host, QEMU's own backup job (blockdev-backup, sync=full) copies
     the disk to <root>/<node>/seed-<t>.raw.part on the storage share. QEMU
     keeps the seed at the instant the job started: a block the VM rewrites
     during the copy is copied first (copy-before-write). The VM keeps
     running; nothing is installed or running inside it for this.
  3. seed-<t>.json records the VM (memory, cores, MAC, firmware, IPs), the
     .part is synced and renamed to seed-<t>.raw - complete, whole, never
     touched again
  4. the storage host (rkcdp-store) makes it sparse and immutable and keeps
     the newest 2 seeds

The seed is crash-consistent (as after a power cut at the job's start):
ext4 replays its journal, Postgres its WAL. A rebuilt node then rejoins
the live primary as a standby (kvmdr-db-fence / heal-standby).

At the TLS only site (KVMDR 3.2-58) the manager and its host have no
share: the share is at the other manager. QEMU's backup job then writes to
an NBD export of the .part that the other manager serves (qemu-nbd on its
127.0.0.1:10810), reached through this manager (kvmdr-receiver
--seed-forward, which takes only this host) and port 8445. seed.json, the
meta and the rename happen on the other manager over ssh (itself through
8445). One port between the sites, no shared storage.

The manager decides where the share is itself (3.2-60): mounted here, or at
the other manager named in kvmdr.conf. A host that cannot see the share (a
new install: hosts get their agent only after pairing) seeds through NBD
too: from this manager's own qemu-nbd when the share is here (HostRelay,
this host only, no 8445), through 8445 when it is at the other manager.

  rkcdp-seed [--root DIR] [--host IP --vmid N|UUID]   (both auto-detected)
  rkcdp-seed --status                             print seed.json
"""
import argparse
import base64
import fcntl
import json
import os
import re
import shlex
import socket
import xml.etree.ElementTree as ET
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rkseed as S  # noqa: E402

CONF = "/etc/rkcdp/rkcdp.conf"
HOSTS_FILE = "/opt/kvmdr/hypervisors.json"
LOCK = "/run/rkcdp-seed.lock"
JOB = "rkcdp-seed"
TARGET = "rkcdp-seed-target"
SSH = ["ssh", "-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8"]
# 3.2-58: the TLS only site
SHARE_STATE = os.environ.get("KVMDR_SHARE_STATE", "/var/lib/kvmdr/share-access.json")
KVMDR_CONF = os.environ.get("KVMDR_CONF", "/opt/kvmdr/kvmdr.conf")
RECEIVER = os.environ.get("KVMDR_RECEIVER", "/opt/kvmdr/kvmdr-receiver")
NBD_PORT = 10810            # qemu-nbd on the other manager, 127.0.0.1 only (kvmdr-receiver SEED_NBD_PORT)
FWD_PORT = 10811            # this manager, for its own host: into 8445
NBD_PID = "/run/rkcdp-seed-nbd.pid"
NBD_EXPORT = "seed"
# 3.2-62: through NBD the manager writes the seed (qemu-nbd). On 7 Dec 2026
# targetga32 went to load 17 and its setup page froze: QEMU's backup job ran
# unthrottled and qemu-nbd (cache=writeback) piled dirty pages on a slow NFS
# share. The job is capped (rkcdp.conf seed_max_mbps, 0 = no cap) and
# qemu-nbd writes through, so the manager never holds more than in flight.
SEED_MAX_MBPS = 30
# 3.2-71: 30, was 100. Skipping zeros (3.2-69) took away the brake the slow
# share had been: the backup then read the manager's own disk on its host as
# fast as it could (102 MB/s). On 8 Dec 2026 that starved the running
# manager's own disk (same host disk, a USB drive on pve): its root journal,
# swap and every process blocked for minutes and targetga32 hung. The seeds
# that ran fine had run at 20 to 30 MB/s.
HEARTBEAT_SEC = 15
# the writer on the manager that has the share (this program, installed by
# rkcdp-setup on both managers)
NBD_SERVE_CMD = [os.environ.get("RKCDP_SEED_BIN", "/opt/rkcdp/rkcdp-seed")]          # seed.json at least this often while copying


def log(msg):
    sys.stderr.write("rkcdp-seed: %s\n" % msg)
    sys.stderr.flush()


def ssh(host, cmd, timeout=60):
    return subprocess.run(SSH + ["root@%s" % host, cmd], capture_output=True, text=True, timeout=timeout)


def host_sh(host, script, timeout=120):
    """Run a bash script on the host; raise with its stderr on failure."""
    b = base64.b64encode(script.encode()).decode()
    r = ssh(host, "echo %s | base64 -d | bash" % b, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError("on %s: %s" % (host, (r.stderr or r.stdout).strip()[-400:]))
    return r.stdout


def offsite_peer(path=None):
    """The other manager from the state kvmdr-receiver writes each minute
    (a fallback for other_manager)."""
    st = S.load_json(path or SHARE_STATE, {}) or {}
    return st.get("peer") if st.get("offsite") is True and st.get("peer") else None


def share_here(root, run=None):
    """3.2-60: the share is mounted on this manager: the filesystem holding
    root (or its nearest existing parent) is not the root disk. Decided here,
    not from the receiver's state file, which pairing can outrun (7 Dec 2026:
    sourcega32 took its share to be local and wrote seed.json to its own
    disk)."""
    run = run or (lambda c: subprocess.run(c, capture_output=True, text=True, timeout=10))
    p = os.path.abspath(root)
    while p != "/" and not os.path.exists(p):
        p = os.path.dirname(p)
    r = run(["findmnt", "-n", "-o", "TARGET", "--target", p])
    return (r.stdout or "").strip() not in ("", "/")


def my_addresses():
    names = {socket.gethostname()}
    try:
        out = subprocess.run(["ip", "-4", "-o", "addr"], capture_output=True, text=True, timeout=5).stdout
        for ln in out.splitlines():
            f = ln.split()
            if "inet" in f:
                names.add(f[f.index("inet") + 1].split("/")[0])
    except Exception:
        pass
    return names


def other_manager(conf_path=None, state_path=None, mine=None):
    """The other manager of the pair: kvmdr.conf [database] host_primary /
    host_failover (pairing writes both before the seeds), else the
    receiver's state."""
    import configparser
    mine = mine if mine is not None else my_addresses()
    c = configparser.ConfigParser()
    try:
        c.read(conf_path or KVMDR_CONF)
        for k in ("host_primary", "host_failover"):
            v = (c.get("database", k, fallback="") or "").strip()
            if v and v not in mine:
                return v
    except Exception:
        pass
    return offsite_peer(state_path)


class HostRelay:
    """3.2-60: the share is on this manager but the host cannot see it.
    bind_ip:FWD_PORT here, for this host only, into this manager's own
    qemu-nbd on 127.0.0.1:NBD_PORT (no 8445: both are on this site)."""

    def __init__(self, bind_ip, host_ip):
        self.bind_ip, self.host_ip, self.srv = bind_ip, host_ip, None

    def start(self):
        srv = socket.socket()
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.bind_ip, FWD_PORT))
        srv.listen(4)
        self.srv = srv
        threading.Thread(target=self._accept, daemon=True).start()
        return self

    def _accept(self):
        while self.srv:
            try:
                c, addr = self.srv.accept()
            except OSError:
                return
            if addr[0] != self.host_ip:
                log("seed relay: refused %s (only %s)" % (addr[0], self.host_ip))
                c.close()
                continue
            try:
                u = socket.create_connection(("127.0.0.1", NBD_PORT), timeout=10)
                u.settimeout(None)
            except OSError as e:
                log("seed relay: qemu-nbd not answering: %s" % e)
                c.close()
                continue
            for a, b in ((c, u), (u, c)):
                threading.Thread(target=self._pipe, args=(a, b), daemon=True).start()

    @staticmethod
    def _pipe(a, b):
        try:
            while True:
                d = a.recv(1 << 20)
                if not d:
                    break
                b.sendall(d)
        except OSError:
            pass
        finally:
            for x in (a, b):
                try:
                    x.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def stop(self):
        srv, self.srv = self.srv, None
        if srv:
            try:
                srv.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            srv.close()


def local_sh(script, timeout=120):
    r = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError((r.stderr or r.stdout).strip()[-400:])
    return r.stdout


def src_ip_towards(ip):
    """This manager's address on the way to ip (the host connects back to it)."""
    out = subprocess.run(["ip", "-4", "route", "get", ip], capture_output=True, text=True, timeout=5).stdout
    m = re.search(r"\bsrc (\d+\.\d+\.\d+\.\d+)", out)
    if not m:
        raise RuntimeError("no route to host %s" % ip)
    return m.group(1)


PEER_CONNECT_SEC = 30       # 3.2-72: was 8 (SSH); 8445 is busy with the seed itself
PEER_TRIES = 4
PEER_CTL = "/run/rkcdp-seed-ssh-%C"


class Remote:
    """Files on the share where it is: the other manager over ssh (TLS only:
    through 8445), or (peer None, run_sh local_sh) this manager.
    3.2-72: one ssh connection for the whole seed (open/close), and calls
    retried when ssh itself fails. On 8 Dec 2026 each progress write opened
    a new ssh through 8445 while 8445 carried the seed; one of them took more
    than 8 s for its banner and that alone failed the seed at 2%."""

    def __init__(self, peer, run_sh=None, sleep=time.sleep):
        self.peer, self.master, self._sleep = peer, False, sleep
        self.sh = run_sh or self._peer_sh

    def _ssh_cmd(self, *extra):
        return (["ssh", "-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes",
                 "-o", "ConnectTimeout=%d" % PEER_CONNECT_SEC, "-o", "ServerAliveInterval=15",
                 "-o", "ServerAliveCountMax=4", "-o", "ControlPath=" + PEER_CTL]
                + list(extra) + ["root@%s" % self.peer])

    def open(self):
        """Start the shared connection (best effort: without it every call
        still connects on its own, with retries)."""
        r = subprocess.run(self._ssh_cmd("-M", "-N", "-f", "-o", "ControlPersist=600"),
                           stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                           timeout=PEER_CONNECT_SEC * 2)
        self.master = r.returncode == 0
        if not self.master:
            log("no shared ssh connection to %s (each call connects on its own)" % self.peer)
        return self

    def close(self):
        if self.master:
            subprocess.run(self._ssh_cmd("-O", "exit"), stdin=subprocess.DEVNULL,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)
            self.master = False

    def _peer_sh(self, script, timeout=120):
        b = base64.b64encode(script.encode()).decode()
        cmd = self._ssh_cmd("-o", "ControlMaster=no") + ["echo %s | base64 -d | bash" % b]
        err = ""
        for i in range(PEER_TRIES):
            try:
                r = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=timeout)
            except subprocess.TimeoutExpired:
                raise RuntimeError("on %s: no answer in %d s" % (self.peer, timeout))
            if r.returncode != 255:          # ran there (255: ssh itself failed)
                if r.returncode != 0:
                    raise RuntimeError("on %s: %s" % (self.peer, (r.stderr or r.stdout).strip()[-400:]))
                return r.stdout
            err = (r.stderr or "").strip()[-400:]
            log("ssh to %s failed (try %d of %d): %s" % (self.peer, i + 1, PEER_TRIES, err))
            self._sleep(5 * (i + 1))
        raise RuntimeError("on %s: %s" % (self.peer, err))

    def write_json(self, path, obj):
        data = base64.b64encode(json.dumps(obj, indent=1).encode()).decode()
        q = shlex.quote
        self.sh("set -e; mkdir -p %s; echo %s | base64 -d > %s; mv -f %s %s"
                % (q(os.path.dirname(path)), data, q(path + ".tmp"), q(path + ".tmp"), q(path)), timeout=60)

    def exists(self, path):
        return "yes" in self.sh("test -e %s && echo yes || true" % shlex.quote(path), timeout=60)

    def isdir(self, path):
        return "yes" in self.sh("test -d %s && echo yes || true" % shlex.quote(path), timeout=60)

    def nbd_start(self, part):
        """The seed writer serving part on 127.0.0.1:NBD_PORT (an old one stopped first)."""
        self.nbd_stop()
        # 3.2-69: the seed's own writer (zeros skipped), not qemu-nbd
        self.sh("set -e; %s --nbd-serve %s --pid-file %s --port %d"
                % (" ".join(shlex.quote(x) for x in NBD_SERVE_CMD), shlex.quote(part), NBD_PID, NBD_PORT),
                timeout=60)

    def nbd_stop(self):
        """The writer fsyncs the file on SIGTERM; wait until it is gone."""
        self.sh("p=$(cat %s 2>/dev/null) || exit 0; kill $p 2>/dev/null || true; "
                "for i in $(seq 1 100); do kill -0 $p 2>/dev/null || break; sleep 0.2; done; rm -f %s"
                % (NBD_PID, NBD_PID), timeout=60)


# ── 3.2-69: the seed's own NBD writer ─────────────────────────────────────
# The share is encrypted (gocryptfs), which cannot punch holes: every zero
# QEMU sent (write-zeroes) was written as encrypted zeros, and each 40 GB
# seed took 41 GB on the share and its full copy time (8 Dec 2026, Pi share
# at ~25 MB/s). The .part is created empty (truncate: a hole costs nothing),
# so this writer stores data and skips zeros. A block already written with
# data and then zeroed again is written as zeros (never assumed empty).
NBD_MAGIC = 0x4e42444d41474943          # "NBDMAGIC"
NBD_IHAVEOPT = 0x49484156454F5054       # "IHAVEOPT"
NBD_OPT_REPLY_MAGIC = 0x3e889045565a9
NBD_REQUEST_MAGIC = 0x25609513
NBD_SIMPLE_REPLY_MAGIC = 0x67446698
NBD_OPT_EXPORT_NAME, NBD_OPT_ABORT, NBD_OPT_INFO, NBD_OPT_GO = 1, 2, 6, 7
NBD_REP_ACK, NBD_REP_INFO, NBD_REP_ERR_UNSUP = 1, 3, (1 << 31) + 1
NBD_INFO_EXPORT, NBD_INFO_BLOCK_SIZE = 0, 3
NBD_FLAG_FIXED_NEWSTYLE, NBD_FLAG_NO_ZEROES = 1, 2
NBD_FLAG_HAS_FLAGS, NBD_FLAG_SEND_FLUSH, NBD_FLAG_SEND_TRIM, NBD_FLAG_SEND_WRITE_ZEROES = 1, 4, 32, 64
NBD_CMD_READ, NBD_CMD_WRITE, NBD_CMD_DISC, NBD_CMD_FLUSH, NBD_CMD_TRIM, NBD_CMD_WRITE_ZEROES = 0, 1, 2, 3, 4, 6
EIO, EINVAL, ENOSPC = 5, 22, 28
ZB = 65536                              # block granularity of the written map
SYNC_EVERY = 64 << 20                   # fdatasync after this much data


def _recvn(c, n):
    buf = bytearray(n)
    v, got = memoryview(buf), 0
    while got < n:
        k = c.recv_into(v[got:], n - got)
        if not k:
            raise EOFError("client went away")
        got += k
    return bytes(buf)


class ZeroSkipWriter:
    """NBD server for one seed file (raw, created empty). Data is written,
    zeros (WRITE_ZEROES, TRIM, an all-zero WRITE) are skipped where nothing
    was written before. Threads per connection; os.pread/pwrite."""

    def __init__(self, path, bind="127.0.0.1", port=NBD_PORT, export=NBD_EXPORT):
        self.path, self.export = path, export
        self.fd = os.open(path, os.O_RDWR)
        self.size = os.fstat(self.fd).st_size
        self.written = set()                 # ZB blocks holding data
        self.lock = threading.Lock()
        self.stats = {"data": 0, "skipped": 0}
        self.unsynced = 0
        self.srv = socket.socket()
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind((bind, port))
        self.srv.listen(8)
        self.port = self.srv.getsockname()[1]
        self.stop_ev = threading.Event()

    def serve(self):
        self.srv.settimeout(1.0)
        while not self.stop_ev.is_set():
            try:
                c, _ = self.srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._client, args=(c,), daemon=True).start()
        self.close()

    def close(self):
        try:
            os.fsync(self.fd)
        except OSError:
            pass
        try:
            os.close(self.fd)
        except OSError:
            pass
        try:
            self.srv.close()
        except OSError:
            pass

    def _blocks(self, off, ln):
        return range(off // ZB, (off + ln + ZB - 1) // ZB)

    def _zero(self, off, ln):
        """Zeros over [off, off+ln): written only where data was before."""
        with self.lock:
            hit = [b for b in self._blocks(off, ln) if b in self.written]
        for b in hit:
            s, e = max(off, b * ZB), min(off + ln, (b + 1) * ZB)
            os.pwrite(self.fd, bytes(e - s), s)
        self.stats["skipped"] += ln

    def _write(self, off, data):
        if not data.strip(b"\0"):
            return self._zero(off, len(data))
        os.pwrite(self.fd, data, off)
        with self.lock:
            self.written.update(self._blocks(off, len(data)))
            self.stats["data"] += len(data)
            self.unsynced += len(data)
            sync = self.unsynced >= SYNC_EVERY
            if sync:
                self.unsynced = 0
        if sync:
            # 3.2-62's rule kept: the manager never holds more than this in
            # dirty pages over a slow share (load 17 on targetga32, 7 Dec)
            os.fdatasync(self.fd)

    def _handshake(self, c):
        import struct
        c.sendall(struct.pack(">QQH", NBD_MAGIC, NBD_IHAVEOPT, NBD_FLAG_FIXED_NEWSTYLE | NBD_FLAG_NO_ZEROES))
        cflags = struct.unpack(">I", _recvn(c, 4))[0]
        tflags = (NBD_FLAG_HAS_FLAGS | NBD_FLAG_SEND_FLUSH | NBD_FLAG_SEND_TRIM | NBD_FLAG_SEND_WRITE_ZEROES)
        while True:
            magic, opt, ln = struct.unpack(">QII", _recvn(c, 16))
            if magic != NBD_IHAVEOPT:
                raise EOFError("bad option magic")
            data = _recvn(c, ln) if ln else b""

            def rep(kind, payload=b""):
                c.sendall(struct.pack(">QIII", NBD_OPT_REPLY_MAGIC, opt, kind, len(payload)) + payload)
            if opt == NBD_OPT_EXPORT_NAME:
                c.sendall(struct.pack(">QH", self.size, tflags) + (b"" if cflags & NBD_FLAG_NO_ZEROES else bytes(124)))
                return
            if opt in (NBD_OPT_GO, NBD_OPT_INFO):
                rep(NBD_REP_INFO, struct.pack(">HQH", NBD_INFO_EXPORT, self.size, tflags))
                rep(NBD_REP_INFO, struct.pack(">HIII", NBD_INFO_BLOCK_SIZE, 1, 4096, 32 << 20))
                rep(NBD_REP_ACK)
                if opt == NBD_OPT_GO:
                    return
                continue
            if opt == NBD_OPT_ABORT:
                rep(NBD_REP_ACK)
                raise EOFError("client aborted")
            rep(NBD_REP_ERR_UNSUP)

    def _client(self, c):
        import struct
        c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        try:
            self._handshake(c)
            while True:
                magic, _flags, typ, handle, off, ln = struct.unpack(">IHHQQI", _recvn(c, 28))
                if magic != NBD_REQUEST_MAGIC:
                    return
                err, out = 0, b""
                if typ == NBD_CMD_WRITE:
                    data = _recvn(c, ln)
                if typ == NBD_CMD_DISC:
                    return
                if off + ln > self.size:
                    err = ENOSPC if typ in (NBD_CMD_WRITE, NBD_CMD_WRITE_ZEROES) else EINVAL
                else:
                    try:
                        if typ == NBD_CMD_READ:
                            out = os.pread(self.fd, ln, off)
                            out += bytes(ln - len(out))
                        elif typ == NBD_CMD_WRITE:
                            self._write(off, data)
                        elif typ in (NBD_CMD_WRITE_ZEROES, NBD_CMD_TRIM):
                            self._zero(off, ln)
                        elif typ == NBD_CMD_FLUSH:
                            # 3.2-75: answered at once, no fsync here. QEMU
                            # sends this at the end of the backup and holds the
                            # VM's own disk until it is answered: on 8 Dec 2026
                            # targetga32 (its writer inside itself, the fsync
                            # through gocryptfs to the Pi) froze for 11 minutes.
                            # The seed is made durable after QEMU lets go: the
                            # writer fsyncs when it stops (close), and the .part
                            # is synced again before it becomes the .raw.
                            pass
                        else:
                            err = EINVAL
                    except OSError as e:
                        err = e.errno or EIO
                c.sendall(struct.pack(">IIQ", NBD_SIMPLE_REPLY_MAGIC, err, handle) + (out if not err else b""))
        except (EOFError, OSError):
            pass
        finally:
            try:
                c.close()
            except OSError:
                pass


def nbd_serve(path, pid_file, bind="127.0.0.1", port=NBD_PORT):
    """--nbd-serve: listen, then fork into the background (as qemu-nbd
    --fork did): the caller returns once the port is open. SIGTERM: fsync
    and exit."""
    import signal
    w = ZeroSkipWriter(path, bind=bind, port=port)
    pid = os.fork()
    if pid:
        with open(pid_file + ".tmp", "w") as f:
            f.write("%d\n" % pid)
        os.replace(pid_file + ".tmp", pid_file)
        return 0
    os.setsid()
    # detach from the caller's pipes (ssh / subprocess wait for them to close)
    dn = os.open(os.devnull, os.O_RDWR)
    for fd in (0, 1, 2):
        os.dup2(dn, fd)
    signal.signal(signal.SIGTERM, lambda *_: w.stop_ev.set())
    signal.signal(signal.SIGINT, lambda *_: w.stop_ev.set())
    try:
        w.serve()
    finally:
        log("seed writer: %d MiB data written, %d MiB of zeros skipped"
            % (w.stats["data"] >> 20, w.stats["skipped"] >> 20))
        os._exit(0)


class SeedForward:
    """kvmdr-receiver --seed-forward: bind_ip:FWD_PORT here, for this host
    only, into the other manager's NBD_PORT through 8445."""

    def __init__(self, bind_ip, host_ip, popen=subprocess.Popen):
        self.bind_ip, self.host_ip, self.popen = bind_ip, host_ip, popen
        self.p = None

    def start(self):
        self.p = self.popen([RECEIVER, "--seed-forward", self.bind_ip, str(FWD_PORT), self.host_ip],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        line = self.p.stdout.readline()
        if not line.startswith("READY"):
            err = ""
            try:
                self.p.kill()
                err = (self.p.stderr.read() or "").strip()[-300:]
            except Exception:
                pass
            raise RuntimeError("seed forward through 8445 did not start: %s" % (err or line.strip() or "no answer"))
        return self

    def stop(self):
        if self.p and self.p.poll() is None:
            self.p.terminate()
            try:
                self.p.wait(timeout=10)
            except Exception:
                self.p.kill()


class HostMonitor:
    """QMP commands to one VM, through Proxmox's own monitor helper on its host
    (the same call rkcdp-rebuild uses for block-stream)."""

    PERL = ("use PVE::QemuServer::Monitor qw(mon_cmd); use JSON; "
            "my $r = mon_cmd($ARGV[0], $ARGV[1], %{decode_json($ARGV[2])}); "
            "print encode_json(ref($r) ? $r : {}), qq{\\n};")

    def __init__(self, host, vmid):
        self.host, self.vmid = host, vmid

    def __call__(self, cmd, **args):
        script = "perl -e '%s' %s %s '%s'" % (self.PERL, self.vmid, cmd, json.dumps(args))
        out = host_sh(self.host, script, timeout=120).strip().splitlines()
        return json.loads(out[-1]) if out else {}


class VirshMonitor:
    """QMP commands to one VM on an oVirt / RHV / OLVM host, through libvirt
    (virsh qemu-monitor-command): the same commands HostMonitor sends."""

    def __init__(self, host, dom):
        self.host, self.vmid = host, dom

    def __call__(self, cmd, **args):
        q = {"execute": cmd}
        if args:
            q["arguments"] = args
        out = host_sh(self.host, "virsh -c qemu:///system qemu-monitor-command %s %s"
                      % (shlex.quote(self.vmid), shlex.quote(json.dumps(q))), timeout=120)
        r = json.loads(out.strip() or "{}")
        if "error" in r:
            raise RuntimeError("%s: %s" % (cmd, r["error"]))
        ret = r.get("return")
        return ret if isinstance(ret, (dict, list)) else {}


def qemu_owner(host, vmid):
    """uid:gid of the VM's own QEMU process on an oVirt host. The seed file is
    owned by it, so QEMU opens it as its owner: group access (kvm, 36) fails
    on NFS servers that look groups up themselves (Debian's nfs-kernel-server
    runs mountd with --manage-gids; the Pi in the lab, 26 Oct 2026)."""
    out = host_sh(host, "p=$(pgrep -f -- '-uuid %s' | head -1); test -n \"$p\" && ps -o uid=,gid= -p $p; true"
                  % vmid, timeout=30).split()
    if len(out) != 2 or not all(x.isdigit() for x in out):
        raise RuntimeError("cannot find the QEMU process of VM %s on %s" % (vmid, host))
    return "%s:%s" % (out[0], out[1])


def is_ovirt(vmid):
    """A Proxmox VM is a numeric vmid; an oVirt one is its uuid."""
    return isinstance(vmid, str) and bool(re.fullmatch(r"[0-9a-fA-F-]{36}", vmid))


def monitor(host, vmid):
    return VirshMonitor(host, vmid) if is_ovirt(vmid) else HostMonitor(host, vmid)


def my_uuid():
    """This VM's SMBIOS UUID: Proxmox sets it per VM (smbios1: uuid=...), so it
    is unique even when a rebuilt VM reuses the old VM's MAC."""
    try:
        with open("/sys/class/dmi/id/product_uuid") as f:
            return f.read().strip().lower()
    except OSError:
        return ""


def find_vm(hosts, uuid):
    """Return (host_ip, vmid) of the one VM whose smbios1 uuid is ours.
    Matching by MAC picked a stale VM on 4 Oct 2026 (old VM 100 and rebuilt
    VM 9100 shared tgt11's MAC), so the seed copied the wrong disk."""
    if not re.fullmatch(r"[0-9a-f-]{36}", uuid or ""):
        raise RuntimeError("cannot read a valid /sys/class/dmi/id/product_uuid: %r" % uuid)
    # Proxmox VE: the smbios1 line of the VM's config. oVirt / RHV / OLVM:
    # the running libvirt domain with our uuid (read-only virsh is enough).
    script = ("if [ -d /etc/pve ]; then "
              "grep -liE '^smbios1:.*uuid=%s' /etc/pve/qemu-server/*.conf 2>/dev/null; "
              "else virsh -r list --uuid 2>/dev/null | grep -qix '%s' && echo OVIRT:%s; fi; true"
              % (uuid, uuid, uuid))
    found = []
    for h in hosts:
        ip = h.get("ip") or h.get("hostname")
        if not ip:
            continue
        r = ssh(ip, script, timeout=30)
        for m in re.finditer(r"/(\d+)\.conf", r.stdout or ""):
            found.append((ip, int(m.group(1))))
        for m in re.finditer(r"OVIRT:([0-9a-fA-F-]{36})", r.stdout or ""):
            found.append((ip, m.group(1).lower()))
    if len(found) > 1:
        raise RuntimeError("SMBIOS uuid %s matches more than one VM: %s" % (uuid, found))
    return found[0] if found else (None, None)


def vm_config(host, vmid):
    """qm config as a dict, and the boot disk's key (scsi0/virtio0/sata0/ide0).
    On oVirt: the libvirt domain XML, and the boot disk's alias (ua-<disk id>)."""
    if is_ovirt(vmid):
        return vm_config_ovirt(host_sh(host, "virsh -r dumpxml %s" % shlex.quote(vmid), timeout=60), vmid, host)
    out = host_sh(host, "qm config %d" % vmid, timeout=60)
    conf = {}
    for line in out.splitlines():
        if ": " in line:
            k, v = line.split(": ", 1)
            conf[k.strip()] = v.strip()
    key = None
    m = re.search(r"order=([^;,\s]+)", conf.get("boot", ""))
    if m and re.fullmatch(r"(scsi|virtio|sata|ide)\d+", m.group(1)) and m.group(1) in conf:
        key = m.group(1)
    if not key:
        key = next((k for k in ("scsi0", "virtio0", "sata0", "ide0") if k in conf), None)
    if not key or "media=cdrom" in conf.get(key, ""):
        raise RuntimeError("cannot find the boot disk of VM %d on %s" % (vmid, host))
    return conf, key


def vm_config_ovirt(xml, vmid="", host=""):
    """(domain XML root, boot disk alias). The boot disk is the disk with
    <boot order='1'/>, else the first disk; its alias is what QEMU calls the
    device (query-block qdev /machine/peripheral/<alias>/...)."""
    dom = ET.fromstring(xml)
    disks = [d for d in dom.findall("./devices/disk") if d.get("device") == "disk"]
    boot = next((d for d in disks if d.find("boot") is not None and d.find("boot").get("order") == "1"), None)
    d = boot if boot is not None else (disks[0] if disks else None)
    al = d.find("alias") if d is not None else None
    if al is None or not al.get("name"):
        raise RuntimeError("cannot find the boot disk of VM %s on %s" % (vmid, host))
    return dom, al.get("name")


def vm_summary(conf, key):
    """What rkcdp-rebuild needs to recreate the VM."""
    if isinstance(conf, ET.Element):
        return vm_summary_ovirt(conf, key)
    mac, bridge = None, None
    m = re.search(r"=([0-9A-Fa-f:]{17})", conf.get("net0", ""))
    if m:
        mac = m.group(1).lower()
    m = re.search(r"bridge=([^,]+)", conf.get("net0", ""))
    if m:
        bridge = m.group(1)
    cores = int(re.match(r"\d+", conf.get("cores", "1")).group(0))
    sockets = int(re.match(r"\d+", conf.get("sockets", "1")).group(0))
    mem = int(re.match(r"\d+", conf.get("memory", "2048")).group(0))
    return {"disk_key": key, "volume": conf[key].split(",")[0], "mem_mb": mem, "cpus": cores * sockets,
            "macs": {"net0": mac} if mac else {}, "bridge": bridge,
            "firmware": "efi" if conf.get("bios") == "ovmf" else "bios",
            "scsihw": conf.get("scsihw"), "machine": conf.get("machine"), "name": conf.get("name")}


def vm_summary_ovirt(dom, key):
    """vm_summary from an oVirt VM's libvirt domain XML."""
    unit = {"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "b": 1, "bytes": 1}
    m = dom.find("memory")
    mem = int(int(m.text) * unit.get(m.get("unit", "KiB"), 1 << 10) / (1 << 20)) if m is not None and m.text else 2048
    v = dom.find("vcpu")
    # oVirt sets the running count in current= and the hotplug maximum as text
    cur = (v.get("current") or v.text or "").strip() if v is not None else ""
    cpus = int(cur) if cur.isdigit() else 1
    nic = dom.find("./devices/interface")
    mac = nic.find("mac").get("address").lower() if nic is not None and nic.find("mac") is not None else None
    src = nic.find("source") if nic is not None else None
    bridge = (src.get("bridge") or src.get("network")) if src is not None else None
    disk = next(d for d in dom.findall("./devices/disk") if (d.find("alias") is not None and d.find("alias").get("name") == key))
    ds = disk.find("source")
    os_ = dom.find("os")
    loader = os_.find("loader") if os_ is not None else None
    efi = os_ is not None and (os_.get("firmware") == "efi" or (loader is not None and "OVMF" in (loader.text or "")))
    typ = os_.find("type") if os_ is not None else None
    return {"platform": "ovirt", "vm_id": (dom.findtext("uuid") or "").strip().lower(),
            "disk_key": key, "volume": (ds.get("file") or ds.get("dev")) if ds is not None else None,
            "mem_mb": mem, "cpus": cpus, "macs": {"net0": mac} if mac else {}, "bridge": bridge,
            "firmware": "efi" if efi else "bios", "scsihw": None,
            "machine": typ.get("machine") if typ is not None else None,
            "name": (dom.findtext("name") or "").strip() or None}


def source_node(mon, key):
    """Node name of the VM's boot disk, for blockdev-backup. Proxmox names the
    drive drive-<key> (-drive) or the qdev <key> (-blockdev); the node name
    itself differs between versions, so read it from query-block."""
    for b in mon("query-block") or []:
        ins = b.get("inserted") or {}
        if not ins.get("node-name"):
            continue
        dev, qdev = b.get("device") or "", b.get("qdev") or ""
        if dev == "drive-" + key or qdev == key or qdev.startswith("/machine/peripheral/%s/" % key) \
                or qdev.rstrip("/").split("/")[-1] == key:
            return ins["node-name"]
    raise RuntimeError("QEMU of this VM has no block device for %s" % key)


def clear_leftover(mon):
    """A seed that died mid-way leaves its job / target node in QEMU."""
    for j in mon("query-jobs") or []:
        if j.get("id") == JOB:
            if j.get("status") not in ("concluded", "null"):
                try:
                    mon("job-cancel", id=JOB, force=True)
                except Exception:
                    pass
                for _ in range(100):
                    if all(x.get("id") != JOB or x.get("status") == "concluded" for x in (mon("query-jobs") or [])):
                        break
                    time.sleep(0.2)
            try:
                mon("job-dismiss", id=JOB)
            except Exception:
                pass
    if any(n.get("node-name") == TARGET for n in (mon("query-named-block-nodes") or [])):
        mon("blockdev-del", **{"node-name": TARGET})


def run_backup(mon, src, part, size, progress, poll=2.0, clock=time.time, sleep=time.sleep, nbd=None, max_mbps=0):
    """Point-in-time copy of node `src` into the (existing, sized) file `part`,
    or (nbd = (ip, port)) into the NBD export of it (TLS only site)."""
    clear_leftover(mon)
    # zero blocks become holes as they are written (detect-zeroes=unmap): the
    # seed is sparse from the start, with no second pass over the share
    f = ({"driver": "nbd", "server": {"type": "inet", "host": nbd[0], "port": str(nbd[1])},
          "export": NBD_EXPORT, "discard": "unmap"} if nbd else
         {"driver": "file", "filename": part, "discard": "unmap"})
    mon("blockdev-add", **{"node-name": TARGET, "driver": "raw",
                           "detect-zeroes": "unmap", "discard": "unmap", "file": f})
    try:
        job = {"job-id": JOB, "device": src, "target": TARGET, "sync": "full", "auto-dismiss": False}
        if max_mbps and max_mbps > 0:
            job["speed"] = int(max_mbps * 1048576)     # bytes per second
        mon("blockdev-backup", **job)
        t0 = clock()
        samples = []
        last = None
        last_write = clock()
        while True:
            j = next((x for x in (mon("query-jobs") or []) if x.get("id") == JOB), None)
            if j is None:
                raise RuntimeError("backup job vanished")
            done, total = j.get("current-progress", 0), j.get("total-progress") or size
            if j.get("status") == "concluded":
                if j.get("error"):
                    raise RuntimeError("backup failed: %s" % j["error"])
                if done < total:
                    raise RuntimeError("backup ended at %d of %d bytes" % (done, total))
                break
            now = clock()
            samples = [s for s in samples if now - s[0] <= 60] + [(now, done)]
            rate = (samples[-1][1] - samples[0][1]) / (samples[-1][0] - samples[0][0]) \
                if len(samples) > 1 and samples[-1][0] > samples[0][0] else 0.0
            pct = int(done * 100 / total) if total else 0
            # 3.2-67: also every HEARTBEAT_SEC. The console takes a seed.json
            # older than 60 s for a dead seed; at the speed of a WAN or a
            # slow share 1% of a 40 GB disk takes longer than that
            if pct != last or now - last_write >= HEARTBEAT_SEC:
                last_write = now
                progress("copy", pct, "copying disk (point in time %s)" % time.strftime(
                    "%H:%M:%S", time.localtime(t0)), done=done, total=total,
                    mbps=round(rate / 1048576, 1), eta_sec=int((total - done) / rate) if rate > 0 else None)
                last = pct
            sleep(poll)
    finally:
        # failure or Ctrl-C: stop QEMU writing (a running job keeps the file
        # and its space even after the .part is deleted), then remove it
        try:
            clear_leftover(mon)
        except BaseException:
            pass
    return t0


def take_seed(nd, mon, sh, key, size, info, progress, clock=time.time, sleep=time.sleep, poll=2.0, owner=None,
              remote=None, forward=None, max_mbps=SEED_MAX_MBPS):
    """One seed into node dir nd. `sh` runs a shell script where the disk is
    (the host): it creates, syncs and renames the file, so the .raw only ever
    appears complete. Returns the final .raw path.
    remote (TLS only site): the share is at the other manager; `sh` runs
    there, qemu-nbd serves the .part, `forward` carries QEMU to it."""
    exists = remote.exists if remote else os.path.exists
    write_json = remote.write_json if remote else S.write_json
    t = int(clock())
    while exists(os.path.join(nd, "seed-%d.raw" % t)) or exists(os.path.join(nd, "seed-%d.raw.part" % t)):
        t += 1
    part = os.path.join(nd, "seed-%d.raw.part" % t)
    final = os.path.join(nd, "seed-%d.raw" % t)
    sh("set -e; rm -f %s; truncate -s %d %s" % (part, size, part)
       # oVirt: owned by the VM's QEMU process (qemu_owner), 0660
       + ("; chown %s %s; chmod 0660 %s" % (owner, part, part) if owner else ""))
    try:
        progress("copy", 0, "starting QEMU backup", total=size)
        nbd = None
        try:
            # 3.2-65: inside the try: a forward that fails to start must not
            # leave qemu-nbd running on the other manager (8 Dec 2026,
            # targetga32: it kept serving a .part already deleted)
            if remote:
                remote.nbd_start(part)
                forward.start()
                nbd = (forward.bind_ip, FWD_PORT)
                progress("copy", 0, ("starting QEMU backup through 8445 to %s" % remote.peer) if remote.peer
                         else "starting QEMU backup through this manager (the host has no share)", total=size)
            t_point = run_backup(mon, source_node(mon, key), part, size, progress, poll=poll, clock=clock,
                                 sleep=sleep, nbd=nbd,
                                 max_mbps=max_mbps if remote else 0)
        finally:
            if remote:
                forward.stop()
                remote.nbd_stop()          # flushes the .part
        progress("finish", 100, "syncing to storage")
        meta = dict(info, time=t_point, size=size, file=os.path.basename(final))
        write_json(os.path.join(nd, "seed-%d.json" % t), meta)
        # 3.2-72: may run twice (retried after a dropped connection)
        sh("set -e; if [ -f %s ]; then sync %s; mv -n %s %s; fi; test -f %s" % (part, part, part, final, final))
    except BaseException:
        try:
            sh("rm -f %s" % part)
        except Exception:
            pass
        raise
    return final, t_point


def clear_leftovers_script(nd):
    q = shlex.quote(nd)
    return ("cd %s 2>/dev/null || exit 0; rm -f seed-*.raw.part; "
            "for j in seed-*.json; do [ -e \"$j\" ] || continue; "
            "[ -e \"${j%%.json}.raw\" ] || rm -f \"$j\"; done" % q)


def seed_max_mbps(conf):
    """Cap for a seed written by this manager (NBD path), from rkcdp.conf."""
    try:
        v = float(conf.get("seed_max_mbps", SEED_MAX_MBPS))
    except (TypeError, ValueError):
        return SEED_MAX_MBPS
    return v if v > 0 else 0


MANAGER_VERSION = os.environ.get("KVMDR_VERSION_FILE", "/opt/kvmdr/VERSION")


def manager_version():
    try:
        with open(MANAGER_VERSION) as f:
            return f.read().strip() or None
    except OSError:
        return None


def main():
    ap = argparse.ArgumentParser(prog="rkcdp-seed")
    ap.add_argument("--root", "--journal", dest="root")
    ap.add_argument("--host")
    ap.add_argument("--vmid")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--nbd-serve", metavar="FILE")
    ap.add_argument("--pid-file", default=NBD_PID)
    ap.add_argument("--port", type=int, default=NBD_PORT)
    a = ap.parse_args()
    if a.nbd_serve:
        return nbd_serve(a.nbd_serve, a.pid_file, port=a.port)

    conf = {"journal": "/replication/_kvmdr/rkcdp", "node": socket.gethostname()}
    conf.update(S.load_json(CONF, {}) or {})
    root = a.root or conf["journal"]
    node = conf.get("node") or socket.gethostname()
    nd = os.path.join(root, node)
    seed_json = os.path.join(nd, "seed.json")

    # 3.2-60: where the share is, decided here: this manager, or the other one
    here = share_here(root)
    peer = None if here else other_manager()
    if peer is None and not here:
        log("no share on this manager and no other manager known (%s)" % KVMDR_CONF)
        return 1
    remote = Remote(peer).open() if peer else None
    try:
        return _main(a, conf, root, node, nd, seed_json, here, peer, remote)
    finally:
        if remote:
            remote.close()


PROGRESS_GRACE_SEC = 300    # 3.2-72: progress writes may fail this long before the seed gives up


def _main(a, conf, root, node, nd, seed_json, here, peer, remote):

    if a.status:
        if remote:
            print(remote.sh("cat %s 2>/dev/null || echo '{}'" % shlex.quote(seed_json)))
            return 0
        print(json.dumps(S.load_json(seed_json, {"phase": "none"}), indent=1))
        return 0

    if not remote:
        os.makedirs(nd, exist_ok=True)
    lockf = open(LOCK, "w")
    try:
        fcntl.flock(lockf, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        log("a seed is already running on this node")
        return 2
    started = time.time()

    last_ok = [time.time()]

    def progress(phase, pct=None, msg="", **kw):
        d = {"phase": phase, "percent": pct, "msg": msg, "time": time.time(), "started": started,
             "node": node, "pid": os.getpid()}
        d.update(kw)
        log("%s %s%s" % (phase, ("%d%% " % pct) if pct is not None else "", msg))
        try:
            (remote.write_json if remote else S.write_json)(seed_json, d)
            last_ok[0] = time.time()
        except Exception as e:
            # 3.2-72: a progress write that fails does not stop the copy
            log("progress not written: %s" % e)
            if phase not in ("failed", "done") and time.time() - last_ok[0] > PROGRESS_GRACE_SEC:
                raise RuntimeError("progress could not be written for %d s: %s" % (PROGRESS_GRACE_SEC, e))
            if phase == "done":
                raise

    try:
        progress("locate", None, "finding this VM on its host")
        # 3.2-75: what an earlier seed of this node left (a VM frozen or reset
        # mid copy, a killed run): its .part, and metadata without a seed.
        # This node's seed lock is held, so no other seed of it is running.
        (remote.sh if remote else local_sh)(clear_leftovers_script(nd), timeout=120)
        host, vmid = a.host, a.vmid
        if vmid and vmid.isdigit():
            vmid = int(vmid)
        elif vmid:
            vmid = vmid.lower()
        if not (host and vmid):
            hosts = [{"ip": a.host}] if a.host else (S.load_json(HOSTS_FILE, []) or [])
            host, vmid = find_vm(hosts, my_uuid())
        if not host or not vmid:
            raise RuntimeError("could not find a VM with this node's SMBIOS uuid on any host in %s" % HOSTS_FILE)
        vconf, key = vm_config(host, vmid)
        forward, nbd_store = None, remote
        if remote:
            # TLS only site: neither this manager nor its host has the share
            if not remote.isdir(root):
                raise RuntimeError("the other manager %s cannot see %s (its repository is not mounted)" % (peer, root))
            forward = SeedForward(src_ip_towards(host), host)
        else:
            # 3.2-60: the share is here, the host has none (a new install:
            # hosts get their agent only after pairing): through this manager.
            # 3.2-69: also when the host has it: a host writing the file
            # itself writes every zero onto the encrypted share; this
            # manager's writer skips them
            nbd_store = Remote(None, run_sh=local_sh)
            forward = HostRelay(src_ip_towards(host), host)
        mon = monitor(host, vmid)
        blk = next(b for b in (mon("query-block") or []) if (b.get("inserted") or {}).get("node-name") == source_node(mon, key))
        size = int(blk["inserted"]["image"]["virtual-size"])
        info = {"node": node, "host": host, "vmid": vmid, "vm": vm_summary(vconf, key),
                "ips": subprocess.run(["hostname", "-I"], capture_output=True, text=True).stdout.split(),
                # the manager software in this seed: the API compares it with
                # the running version to tell whether a reseed is needed
                "version": manager_version()}
        progress("locate", 0, "VM %s on %s, disk %s" % (vmid, host, key), host=host, vmid=vmid, total=size)
        sh = (lambda s: nbd_store.sh(s, timeout=600)) if nbd_store else (lambda s: host_sh(host, s, timeout=600))
        final, t_point = take_seed(nd, mon, sh, key, size, info, progress,
                                   owner=qemu_owner(host, vmid) if is_ovirt(vmid) and not nbd_store else None,
                                   remote=nbd_store, forward=forward, max_mbps=seed_max_mbps(conf))
        progress("done", 100, "seed taken %s" % time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t_point)),
                 file=os.path.basename(final), seed_time=t_point, host=host, vmid=vmid, total=size)
        return 0
    except Exception as e:
        progress("failed", None, str(e))
        log("FAILED: %s" % e)
        return 1


if __name__ == "__main__":
    import rkver
    rkver.handle_argv("rkcdp-seed")
    sys.exit(main())
