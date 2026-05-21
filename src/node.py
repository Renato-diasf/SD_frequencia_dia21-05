import os
import time
import threading
import json
import zmq
import random

# Simple Bully algorithm using ZeroMQ
# Each node exposes a REP socket on port 6000+id for RPC (ping/election)
# Leader publishes heartbeats on PUB port 7000

NODE_ID = int(os.environ.get("NODE_ID", "1"))
NODE_IDS = [int(x) for x in os.environ.get("NODE_IDS", "1,2,3,4").split(",")]
BASE_RPC_PORT = 6000
HEARTBEAT_PORT = 7000

ctx = zmq.Context()

def rpc_address(node_id):
    return f"tcp://node{node_id}:{BASE_RPC_PORT + node_id}"

def heartbeat_address():
    return f"tcp://0.0.0.0:{HEARTBEAT_PORT}"

class Node:
    def __init__(self, node_id, all_ids):
        self.id = node_id
        self.all_ids = sorted(all_ids)
        self.leader = None
        self.running = True

        # EWMA RTT estimate
        self.alpha = 0.3
        self.rtt = 0.5

        # RPC REP socket
        self.rep = ctx.socket(zmq.REP)
        self.rep.bind(f"tcp://0.0.0.0:{BASE_RPC_PORT + self.id}")

        # PUB for heartbeats (only leader binds)
        self.pub = ctx.socket(zmq.PUB)

        # SUB for heartbeats (all subscribe)
        self.sub = ctx.socket(zmq.SUB)
        self.sub.setsockopt_string(zmq.SUBSCRIBE, "")

        # start RPC loop
        self.threads = []
        t = threading.Thread(target=self.rpc_loop, daemon=True)
        t.start(); self.threads.append(t)

        # connect to peers' RPC endpoints
        self.peer_reqs = {}
        for nid in self.all_ids:
            if nid == self.id: continue
            sock = ctx.socket(zmq.REQ)
            sock.connect(rpc_address(nid))
            self.peer_reqs[nid] = sock

        # connect to heartbeat pub from all (will filter by message)
        for nid in self.all_ids:
            if nid == self.id:
                # leader will bind its own
                continue
            self.sub.connect(f"tcp://node{nid}:{HEARTBEAT_PORT}")

        t2 = threading.Thread(target=self.heartbeat_listener, daemon=True)
        t2.start(); self.threads.append(t2)

        t3 = threading.Thread(target=self.monitor_loop, daemon=True)
        t3.start(); self.threads.append(t3)

    def log(self, *parts):
        ts = time.time()
        print(f"[{ts:.3f}] Node{self.id} |", *parts)

    def rpc_loop(self):
        while self.running:
            try:
                msg = self.rep.recv_json(flags=0)
                mtype = msg.get("type")
                if mtype == "ping":
                    # respond to ping
                    self.rep.send_json({"type":"pong"})
                elif mtype == "election":
                    # a lower id asked this node to participate
                    self.log("received election from", msg.get("from"))
                    self.rep.send_json({"type":"alive"})
                    # start own election if higher id than sender
                    threading.Thread(target=self.start_election, daemon=True).start()
                elif mtype == "coordinator":
                    new_leader = msg.get("leader")
                    self.leader = new_leader
                    self.log("recognized new leader", new_leader)
                    self.rep.send_json({"type":"ok"})
                else:
                    self.rep.send_json({"type":"unknown"})
            except Exception as e:
                time.sleep(0.1)

    def send_rpc(self, nid, msg, timeout=2.0):
        sock = self.peer_reqs.get(nid)
        if not sock:
            return None
        try:
            sock.send_json(msg)
            poll = zmq.Poller(); poll.register(sock, zmq.POLLIN)
            socks = dict(poll.poll(int(timeout*1000)))
            if sock in socks:
                return sock.recv_json()
        except Exception:
            return None

    def start_election(self):
        self.log("starting election")
        higher = [n for n in self.all_ids if n > self.id]
        got_response = False
        for h in higher:
            r = self.send_rpc(h, {"type":"election","from":self.id}, timeout=1.0)
            if r:
                got_response = True
        if not got_response:
            # become leader
            self.become_leader()
        else:
            # wait for coordinator message
            self.log("waiting for coordinator announcement")

    def become_leader(self):
        self.leader = self.id
        self.log("becoming leader")
        # bind PUB
        try:
            self.pub.bind(f"tcp://0.0.0.0:{HEARTBEAT_PORT}")
        except Exception:
            pass
        threading.Thread(target=self.leader_heartbeat_loop, daemon=True).start()

    def leader_heartbeat_loop(self):
        while self.leader == self.id and self.running:
            msg = json.dumps({"type":"heartbeat","leader":self.id, "ts":time.time()})
            try:
                self.pub.send_string(msg)
            except Exception:
                pass
            time.sleep(0.5)

    def heartbeat_listener(self):
        last_hb = time.time()
        while self.running:
            try:
                msg = self.sub.recv_string(flags=zmq.NOBLOCK)
                j = json.loads(msg)
                if j.get("type") == "heartbeat":
                    leader = j.get("leader")
                    if leader != self.leader:
                        self.log("heard heartbeat from leader", leader)
                    self.leader = leader
                    last_hb = time.time()
            except zmq.Again:
                time.sleep(0.1)

    def monitor_loop(self):
        # monitor leader heartbeats and measure RTT periodically
        last_ping = 0
        last_hb_time = time.time()
        while self.running:
            if self.leader and self.leader != self.id:
                # ping leader to measure RTT
                now = time.time()
                if now - last_ping > 1.0:
                    last_ping = now
                    t0 = time.time()
                    r = self.send_rpc(self.leader, {"type":"ping"}, timeout=2.0)
                    if r:
                        sample = time.time() - t0
                        self.rtt = self.alpha * sample + (1 - self.alpha) * self.rtt
                    # compute adaptive timeout
                    adaptive_timeout = max(0.5, 3 * self.rtt)
                    # check last heartbeat
                    # If we've not seen heartbeat within adaptive_timeout, start election
                    # (we rely on heartbeat_listener updating self.leader)
                    if time.time() - last_hb_time > adaptive_timeout:
                        self.log("no heartbeat within adaptive timeout, suspecting leader")
                        self.start_election()
                time.sleep(0.2)
            else:
                # no leader known, attempt election
                self.start_election()
                time.sleep(1.0 + random.random()*1.0)

    def stop(self):
        self.running = False


if __name__ == '__main__':
    # small random startup delay to vary order
    time.sleep(random.random()*2.0)
    node = Node(NODE_ID, NODE_IDS)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        node.stop()
