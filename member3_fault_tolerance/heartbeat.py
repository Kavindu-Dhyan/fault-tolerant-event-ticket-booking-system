"""
MEMBER 3 - FAULT TOLERANCE (failure detection part)

How we notice that a node has crashed:
  - The leader sends a heartbeat to every follower every 0.2 s.
  - FOLLOWER: if it hears nothing from the leader for its election timeout
    (a random time between 1 and 2 s) it decides the leader is dead and starts
    an election -> a new leader takes over (failover). Only one election runs
    at a time on a node; if it fails, the node waits a new random time and retries.
  - LEADER: remembers when each follower last answered. A follower silent for
    more than 1 s is "suspected". If the leader cannot reach a majority, it
    knows it is probably cut off (partition) and stops accepting bookings.
"""

import random
import threading
import time

from common.config import ELECTION_TIMEOUT, PEERS, SUSPECT_AFTER, CLUSTER_SIZE


class FailureDetector:
    def __init__(self, log):
        self.log = log                       # function used for printing log lines
        self.raft = None                     # connected later in node.py
        self.last_ack = {peer: 0.0 for peer in PEERS}
        self.suspected = set(PEERS)
        self.election_running = False        # True while an election is in progress
        self.reset_timer()

    # ---------------- Part 1: follower side ----------------
    def reset_timer(self):
        """Restart the election timer with a new random timeout."""
        self.last_heard = time.monotonic()
        self.timeout = random.uniform(*ELECTION_TIMEOUT)

    def heard_from_leader(self):
        self.last_heard = time.monotonic()

    # ---------------- Part 2: leader side ----------------
    def peer_answered(self, peer):
        self.last_ack[peer] = time.monotonic()
        if peer in self.suspected:
            self.suspected.discard(peer)
            self.log(f"peer {peer} is alive")

    def alive_peers(self):
        now = time.monotonic()
        return [p for p in PEERS if now - self.last_ack[p] < SUSPECT_AFTER]

    def can_reach_majority(self):
        return len(self.alive_peers()) + 1 > CLUSTER_SIZE // 2

    # ---------------- Part 3: background checking loop ----------------
    def run(self):
        while True:
            time.sleep(0.05)
            if self.raft.role == "leader":
                for peer in PEERS:
                    if peer not in self.suspected and peer not in self.alive_peers():
                        self.suspected.add(peer)
                        self.log(f"peer {peer} SUSPECTED failed (no answer for {SUSPECT_AFTER}s)")
            else:
                silence = time.monotonic() - self.last_heard
                # never start a second election while the previous one is still running
                if silence > self.timeout and not self.election_running:
                    self.log(f"no heartbeat from leader for {silence:.2f}s -> start election")
                    self.reset_timer()
                    self.election_running = True
                    threading.Thread(target=self.run_election, daemon=True).start()

    def run_election(self):
        try:
            self.raft.start_election()
        finally:
            self.election_running = False
            self.reset_timer()            # wait a new random time before any retry
