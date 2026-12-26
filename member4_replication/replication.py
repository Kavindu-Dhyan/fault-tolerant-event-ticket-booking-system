"""
MEMBER 4 - REPLICATION AND CONSISTENCY (the leader side)

Replication strategy: leader-based (primary-backup) with MAJORITY QUORUM.
  - Bookings: the leader adds the request to its log, copies it to all followers and
    answers the customer only when a majority (3 of 5) has stored it.
  - Followers that are behind (slow, partitioned or restarted) are sent everything they
    are missing (catch-up).

Consistency model: STRONG consistency.
  - Only the leader answers, and only while it can reach a majority. A leader that is
    cut off in a small partition refuses requests instead of giving an old seat map.
  - Why: for ticket booking, showing a seat as free when it is already sold (or selling it
    twice) is worse than asking the customer to retry a second later.
"""
import threading
import time

from common.config import HEARTBEAT_INTERVAL, NODE_ID, PEERS, WRITE_TIMEOUT


class Replication:
    def __init__(self, raft, network, clock, detector, bookings):
        self.raft = raft
        self.network = network
        self.clock = clock
        self.detector = detector
        self.bookings = bookings
        self.next_index = {}         # next log index to send to each follower
        self.match_index = {}        # highest log index each follower is known to have
        self.sending = set()         # followers we are currently sending to

    # ---------------- Part 1: sending the log to followers ----------------
    def start_as_leader(self):
        for peer in PEERS:
            self.next_index[peer] = self.raft.last_index() + 1
            self.match_index[peer] = 0
        self.send_to_all()

    def heartbeat_loop(self):
        """Every 0.2 s the leader sends new entries (or an empty heartbeat) to everyone."""
        while True:
            if self.raft.role == "leader":
                self.send_to_all()
            time.sleep(HEARTBEAT_INTERVAL)

    def send_to_all(self):
        with self.raft.lock:
            for peer in PEERS:
                if peer not in self.sending:
                    self.sending.add(peer)
                    threading.Thread(target=self.send_to, args=(peer,), daemon=True).start()

    def send_to(self, peer):
        try:
            for _ in range(20):              # repeat while the follower is behind (catch-up)
                with self.raft.lock:
                    if self.raft.role != "leader":
                        return
                    term = self.raft.term
                    prev = self.next_index[peer] - 1
                    request = {"term": term, "leader": NODE_ID,
                               "prev_index": prev, "prev_term": self.raft.term_at(prev),
                               "entries": self.raft.log[prev:],
                               "leader_commit": self.raft.commit_index,
                               "lamport": self.clock.tick()}

                reply = self.network.post(peer, "/append", request)
                if reply is None:
                    return                    # follower down or unreachable

                with self.raft.lock:
                    self.clock.update(reply["lamport"])
                    if reply["term"] > self.raft.term:
                        self.raft.become_follower(reply["term"])
                        return
                    if self.raft.role != "leader" or self.raft.term != term:
                        return
                    self.detector.peer_answered(peer)
                    if reply["success"]:
                        self.match_index[peer] = reply["match_index"]
                        self.next_index[peer] = reply["match_index"] + 1
                        self.raft.update_commit_index(self.match_index)
                        if self.next_index[peer] > self.raft.last_index():
                            return            # follower is up to date
                    else:
                        self.next_index[peer] = reply["hint"]
        finally:
            with self.raft.lock:
                self.sending.discard(peer)


    # ---------------- Part 2: handling a booking from a client ----------------
    def submit(self, request):
        with self.raft.lock:
            if self.raft.role != "leader":
                return {"ok": False, "error": "not_leader", "leader": self.raft.leader_id}
            if not self.detector.can_reach_majority():
                return {"ok": False, "error": "no_majority (this node may be partitioned)"}

            request_id = request["request_id"]
            if request_id in self.bookings.results:
                return {"ok": True, "duplicate": True, **self.bookings.results[request_id]}

            entry = dict(request, term=self.raft.term, leader=NODE_ID,
                         lamport=self.clock.tick(),
                         raw_time=self.clock.physical(), synced_time=self.clock.synced())
            self.raft.log.append(entry)
            self.raft.save()
            index = self.raft.last_index()
            term = self.raft.term

        self.send_to_all()

        # Wait until the entry is committed and applied
        deadline = time.monotonic() + WRITE_TIMEOUT
        while time.monotonic() < deadline:
            with self.raft.lock:
                if self.raft.last_applied >= index:
                    return {"ok": True, **self.bookings.results[request_id]}
                if self.raft.term != term or not self.detector.can_reach_majority():
                    return {"ok": False, "error": "lost leadership, please retry"}
            time.sleep(0.01)

        return {"ok": False, "error": "timeout, please retry"}
 
 
    # ---------------- Part 3: strong reads ----------------
    def read_seats(self):
        with self.raft.lock:
            if self.raft.role != "leader":
                return {"ok": False, "error": "not_leader", "leader": self.raft.leader_id}
            if not self.detector.can_reach_majority():
                return {"ok": False, "error": "no_majority (this node may be partitioned)"}
            if self.raft.term_at(self.raft.commit_index) != self.raft.term:
                return {"ok": False, "error": "new leader not ready yet, please retry"}
            free = self.bookings.free_seats()
            return {"ok": True, "free_count": len(free), "free": free,
                    "booked": {s: c for s, c in self.bookings.seats.items() if c}}
