#!/usr/bin/env python3
"""The network between the members of a core cluster on one host, one UDP relay per member port. A member that lists the
others under relay_host(i) reaches member i through it: 127.0.1.<i + 1>:<port> is passed on to 127.0.0.1:<port>, and the
answers go back the way they came.

"hold <i>" on stdin keeps the log from member i, "pass" ends it. Each command is answered with one line, "pass" with the
number of frames dropped.

usage: log_relay.py <port base> <port stride>
"""
import selectors
import socket
import struct
import sys

MEMBERS = 3
OFFSETS = {"archive": 1, "ingress": 2, "consensus": 3, "log": 4, "transfer": 5}  # cluster-kit's ClusterPorts
DATA_FRAME = 1
BUFFER = 4 * 1024 * 1024


def relay_host(member):
    return f"127.0.1.{member + 1}"


def udp(address):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, BUFFER)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, BUFFER)
    s.bind(address)
    s.setblocking(False)
    return s


def log_payload(packet):
    """True for an Aeron data frame that carries something; a heartbeat is a data frame of length 0."""
    length, _, _, kind = struct.unpack_from("<iBBH", packet) if len(packet) >= 8 else (0, 0, 0, 0)
    return kind == DATA_FRAME and length != 0


def main():
    base, stride = int(sys.argv[1]), int(sys.argv[2])
    poll = selectors.DefaultSelector()
    held, dropped = None, 0

    def receive(sock):
        for _ in range(64):
            try:
                yield sock.recvfrom(65536)
            except BlockingIOError:
                return
            except ConnectionRefusedError:  # a member that is away
                continue

    def send(sock, packet, address):
        try:
            sock.sendto(packet, address)
        except (BlockingIOError, ConnectionRefusedError):
            pass  # lost, as on any network

    def back(front, sender, upstream):
        for packet, _ in receive(upstream):
            send(front, packet, sender)

    def forward(front, member, is_log, port, upstreams):
        nonlocal dropped
        for packet, sender in receive(front):
            if is_log and member == held and log_payload(packet):
                dropped += 1
                continue
            if sender not in upstreams:
                up = upstreams[sender] = udp(("127.0.0.1", 0))
                poll.register(up, selectors.EVENT_READ, lambda up=up, sender=sender: back(front, sender, up))
            send(upstreams[sender], packet, ("127.0.0.1", port))

    for member in range(MEMBERS):
        for name, offset in OFFSETS.items():
            port = base + member * stride + offset
            front = udp((relay_host(member), port))
            poll.register(front, selectors.EVENT_READ, lambda a=(front, member, name == "log", port, {}): forward(*a))
    poll.register(sys.stdin, selectors.EVENT_READ, None)
    print("ready", flush=True)
    while True:
        for key, _ in poll.select():
            if key.data is not None:
                key.data()
                continue
            words = sys.stdin.readline().split()
            if not words:
                return
            if words[0] == "hold":
                held, dropped = int(words[1]), 0
                print("held", flush=True)
            else:
                held = None
                print(dropped, flush=True)


if __name__ == "__main__":
    main()
