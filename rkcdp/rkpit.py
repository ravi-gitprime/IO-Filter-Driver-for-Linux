#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""
rkpit - recovery points of a node's journal.

  rkcdp-pit points <node_dir>                      list checkpoints (seq, time)
  rkcdp-pit serve  <node_dir> [--seq N | --at T]   export that point over NBD,
                   [--bind 0.0.0.0] [--port 10809]  read-only, until killed

The export is the disk exactly as it was at the checkpoint: base.raw plus
the journal up to it. QEMU reads it as nbd://host:port/<node>. Nothing is
ever written; while serving, a lease stops retention from folding the base.

NBD: fixed newstyle handshake, options EXPORT_NAME / INFO / GO / LIST /
ABORT, simple replies only (structured replies declined), commands READ,
DISC, FLUSH, CACHE; writes and trims are refused (EPERM).
"""
import argparse
import os
import socket
import struct
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rkjournal as J  # noqa: E402

NBDMAGIC = 0x4E42444D41474943
IHAVEOPT = 0x49484156454F5054
REPLY_MAGIC = 0x3E889045565A9
REQ_MAGIC = 0x25609513
SIMPLE_REPLY = 0x67446698

FLAG_FIXED_NEWSTYLE, FLAG_NO_ZEROES = 1, 2
OPT_EXPORT_NAME, OPT_ABORT, OPT_LIST, OPT_INFO, OPT_GO = 1, 2, 3, 6, 7
REP_ACK, REP_SERVER, REP_INFO = 1, 2, 3
REP_ERR_UNSUP = (1 << 31) + 1
REP_ERR_UNKNOWN = (1 << 31) + 6
INFO_EXPORT = 0
TFLAG_HAS_FLAGS, TFLAG_READ_ONLY, TFLAG_SEND_FLUSH, TFLAG_CAN_MULTI_CONN = 1, 2, 4, 1 << 8
CMD_READ, CMD_WRITE, CMD_DISC, CMD_FLUSH, CMD_TRIM, CMD_CACHE = 0, 1, 2, 3, 4, 5
EPERM, EINVAL = 1, 22
MAX_READ = 32 << 20


def log(msg):
    sys.stderr.write("rkcdp-pit: %s\n" % msg)
    sys.stderr.flush()


def recv(sock, n):
    buf = bytearray()
    while len(buf) < n:
        got = sock.recv(n - len(buf))
        if not got:
            raise ConnectionError("client closed")
        buf += got
    return bytes(buf)


class Export:
    """One point, shared by every connection (reads are pread: thread-safe)."""

    def __init__(self, view, name):
        self.view, self.name = view, name
        self.tflags = TFLAG_HAS_FLAGS | TFLAG_READ_ONLY | TFLAG_SEND_FLUSH | TFLAG_CAN_MULTI_CONN

    def handle(self, sock):
        sock.sendall(struct.pack(">QQH", NBDMAGIC, IHAVEOPT, FLAG_FIXED_NEWSTYLE | FLAG_NO_ZEROES))
        cflags = struct.unpack(">I", recv(sock, 4))[0]
        no_zeroes = bool(cflags & FLAG_NO_ZEROES)
        if not self.options(sock, no_zeroes):
            return
        self.transmit(sock)

    def _reply(self, sock, opt, rtype, data=b""):
        sock.sendall(struct.pack(">QIII", REPLY_MAGIC, opt, rtype, len(data)) + data)

    def options(self, sock, no_zeroes):
        while True:
            magic, opt, ln = struct.unpack(">QII", recv(sock, 16))
            if magic != IHAVEOPT:
                return False
            data = recv(sock, ln)
            if opt == OPT_EXPORT_NAME:
                sock.sendall(struct.pack(">QH", self.view.size, self.tflags)
                             + (b"" if no_zeroes else bytes(124)))
                return True
            if opt == OPT_ABORT:
                self._reply(sock, opt, REP_ACK)
                return False
            if opt == OPT_LIST:
                name = self.name.encode()
                self._reply(sock, opt, REP_SERVER, struct.pack(">I", len(name)) + name)
                self._reply(sock, opt, REP_ACK)
                continue
            if opt in (OPT_INFO, OPT_GO):
                nlen = struct.unpack(">I", data[:4])[0]
                want = data[4:4 + nlen].decode(errors="replace")
                if want not in ("", self.name):
                    self._reply(sock, opt, REP_ERR_UNKNOWN, b"no such export")
                    continue
                self._reply(sock, opt, REP_INFO,
                            struct.pack(">HQH", INFO_EXPORT, self.view.size, self.tflags))
                self._reply(sock, opt, REP_ACK)
                if opt == OPT_GO:
                    return True
                continue
            self._reply(sock, opt, REP_ERR_UNSUP)      # incl. STARTTLS, STRUCTURED_REPLY

    def transmit(self, sock):
        while True:
            magic, _flags, cmd, handle, off, ln = struct.unpack(">IHHQQI", recv(sock, 28))
            if magic != REQ_MAGIC:
                return
            if cmd == CMD_WRITE:
                recv(sock, ln)                          # drain the payload, then refuse
                sock.sendall(struct.pack(">IIQ", SIMPLE_REPLY, EPERM, handle))
            elif cmd == CMD_READ:
                if ln > MAX_READ or off + ln > self.view.size:
                    sock.sendall(struct.pack(">IIQ", SIMPLE_REPLY, EINVAL, handle))
                else:
                    sock.sendall(struct.pack(">IIQ", SIMPLE_REPLY, 0, handle) + self.view.read(off, ln))
            elif cmd == CMD_DISC:
                return
            elif cmd in (CMD_FLUSH, CMD_CACHE):
                sock.sendall(struct.pack(">IIQ", SIMPLE_REPLY, 0, handle))
            else:                                       # TRIM, WRITE_ZEROES, ...
                sock.sendall(struct.pack(">IIQ", SIMPLE_REPLY, EPERM, handle))


def pick(node_dir, seq=None, at=None):
    pts = J.checkpoints(node_dir)
    if not pts:
        raise SystemExit("no recoverable point in %s" % node_dir)
    if seq is not None:
        return seq
    if at is not None:
        ok = [s for s, t in pts if t is not None and t <= at]
        if not ok:
            raise SystemExit("no point at or before %s (oldest is %s)" % (at, pts[0][1]))
        return ok[-1]
    return pts[-1][0]


class RawView:
    """A seed file as an export: the same read()/size interface as a point."""

    def __init__(self, path):
        self.path = path
        self.fd = os.open(path, os.O_RDONLY)
        self.size = os.fstat(self.fd).st_size

    def read(self, off, ln):
        out = os.pread(self.fd, ln, off)
        return out + bytes(ln - len(out))

    def close(self):
        os.close(self.fd)


def serve_view(view, name, bind, port, ready=None, stop=None):
    """Serve `view` read-only over NBD until `stop` (threading.Event) is set."""
    exp = Export(view, name)
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((bind, port))
    srv.listen(8)
    log("serving nbd://%s:%d/%s (read-only)" % (bind, srv.getsockname()[1], name))
    if ready:
        ready(srv.getsockname()[1])

    def client(c, addr):
        c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        try:
            exp.handle(c)
        except (ConnectionError, OSError):
            pass
        finally:
            c.close()
    srv.settimeout(1.0)
    try:
        while not (stop and stop.is_set()):
            try:
                c, addr = srv.accept()
            except socket.timeout:
                continue
            threading.Thread(target=client, args=(c, addr), daemon=True).start()
    finally:
        srv.close()


def serve_seed(path, name, bind, port, ready=None, stop=None):
    """Serve a seed file (immutable on the share: no lease needed)."""
    view = RawView(path)
    log("seed %s, %d bytes" % (os.path.basename(path), view.size))
    try:
        serve_view(view, name, bind, port, ready, stop)
    finally:
        view.close()


def serve(node_dir, seq, bind, port, ready=None, stop=None):
    """Serve until killed, or until `stop` (threading.Event) is set."""
    t0 = time.time()
    view = J.PointView(node_dir, seq)
    name = os.path.basename(os.path.normpath(node_dir))
    log("point seq %d (%s), indexed %d extents in %.1fs" % (
        view.seq, time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(view.time)), len(view.map), time.time() - t0))
    lease_name = "pit-%s-%d" % (socket.gethostname(), os.getpid())
    J.lease(node_dir, lease_name, time.time())

    def keep_lease():
        while True:
            time.sleep(30)
            J.lease(node_dir, lease_name, time.time())
    threading.Thread(target=keep_lease, daemon=True).start()
    try:
        serve_view(view, name, bind, port, ready, stop)
    finally:
        try:
            os.unlink(os.path.join(node_dir, "leases", lease_name))
        except OSError:
            pass


def main():
    ap = argparse.ArgumentParser(prog="rkcdp-pit")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("points")
    p.add_argument("node_dir")
    s = sub.add_parser("serve")
    s.add_argument("node_dir")
    g = s.add_mutually_exclusive_group()
    g.add_argument("--seq", type=int)
    g.add_argument("--at", type=float, help="epoch seconds: newest point at or before")
    s.add_argument("--bind", default="0.0.0.0")
    s.add_argument("--port", type=int, default=10809)
    a = ap.parse_args()
    if a.cmd == "points":
        for seq, t in J.checkpoints(a.node_dir):
            print("%d\t%s" % (seq, time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(t)) if t else "-"))
        return
    serve(a.node_dir, pick(a.node_dir, a.seq, a.at), a.bind, a.port)


if __name__ == "__main__":
    main()
