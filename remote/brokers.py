# Prints the remote brokers' advertised "host:port"s, asked through the SOCKS proxy (read-only Metadata v1, no topics).
# Usage: python3 -I brokers.py <bootstrap ip> <port> <socks port>
import socket, struct, sys
host, port, sp = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
s = socket.create_connection(("127.0.0.1", sp), timeout=15)
s.sendall(b"\x05\x01\x00"); assert s.recv(2) == b"\x05\x00", "SOCKS handshake refused"
s.sendall(b"\x05\x01\x00\x01" + socket.inet_aton(host) + struct.pack(">H", port))
r = s.recv(10); assert r[1] == 0, "SOCKS could not reach %s:%d (code %d)" % (host, port, r[1])
def rx(n):
    b = b""
    while len(b) < n:
        c = s.recv(n - len(b)); assert c, "broker closed the connection"; b += c
    return b
cl = b"remote.sh"; m = struct.pack(">hhih", 3, 1, 1, len(cl)) + cl + struct.pack(">i", 0)
s.sendall(struct.pack(">i", len(m)) + m); d = rx(struct.unpack(">i", rx(4))[0])[4:]
o = 4; out = []
for _ in range(struct.unpack(">i", d[:4])[0]):
    o += 4; n = struct.unpack(">h", d[o:o+2])[0]; h = d[o+2:o+2+n].decode(); o += 2 + n
    p = struct.unpack(">i", d[o:o+4])[0]; o += 4; n = struct.unpack(">h", d[o:o+2])[0]; o += 2 + max(n, 0)
    out.append("%s:%d" % (h, p))
print(" ".join(sorted(out)))
