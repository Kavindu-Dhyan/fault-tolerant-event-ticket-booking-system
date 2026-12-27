"""

Every node is a "follower", "candidate" or "leader". Time is split into numbered terms.

Election:
  - When the failure detector says the leader is gone, a follower becomes a candidate,
    adds 1 to the term, votes for itself and asks the others for their vote.
  - A node gives at most ONE vote per term, and only to a candidate whose log is at
    least as up to date as its own.
  - A candidate with votes from a majority (3 of 5) becomes leader.
  => at most one leader per term, and the new leader always has every committed booking.

Agreement:
  - The leader puts every booking into its log and copies it to the followers.
  - A log entry is COMMITTED when a majority of nodes have it. Committed entries are
    never removed, and they are applied to the booking system on every node.

The log is a Python list; log index 1 is self.log[0].
"""
import threading
from concurrent.futures import ThreadPoolExecutor

from common.config import MAJORITY, NODE_ID, PEERS


class Raft:
    def __init__(self, network, clock, storage, detector, bookings, log):
        self.network = network
        self.clock = clock
        self.storage = storage
        self.detector = detector
        self.bookings = bookings
        self.print_log = log
        self.replication = None              # connected later in node.py
        self.lock = threading.RLock()        # one lock protects all Raft state

        # ---------------- Part 1: state (recovered from disk after a restart) ----------------
        saved = storage.load()
        self.term = saved["term"]
        self.voted_for = saved["voted_for"]
        self.log = saved["log"]
        self.role = "follower"
        self.leader_id = None
        self.commit_index = 0                # highest log index known to be committed
        self.last_applied = 0                # highest log index applied to the bookings
        if self.log:
            self.print_log(f"recovered from disk: term {self.term}, {len(self.log)} log entries")

    def last_index(self):
        return len(self.log)

    def term_at(self, index):
        if 1 <= index <= len(self.log):
            return self.log[index - 1]["term"]
        return 0

    def save(self):
        self.storage.save(self.term, self.voted_for, self.log)

    def become_follower(self, term):
        if term > self.term:
            self.term = term
            self.voted_for = None
            self.save()
        if self.role != "follower":
            self.print_log(f"stepping down to follower in term {self.term}")
        self.role = "follower"

        
    # ---------------- Part 2: election (candidate side) ----------------
    def start_election(self):
        with self.lock:
            if self.role == "leader":
                return
            self.role = "candidate"
            self.term += 1
            self.voted_for = NODE_ID
            self.leader_id = None
            self.save()
            my_term = self.term
            request = {"term": my_term, "candidate": NODE_ID,
                       "last_index": self.last_index(),
                       "last_term": self.term_at(self.last_index()),
                       "lamport": self.clock.tick()}
        self.print_log(f"CANDIDATE in term {my_term}, asking for votes")

        # ask all peers at the same time
        with ThreadPoolExecutor(max(1, len(PEERS))) as pool:
            replies = list(pool.map(lambda peer: self.network.post(peer, "/vote", dict(request)), PEERS))

        votes = 1                            # we vote for ourselves
        with self.lock:
            for reply in replies:
                if reply is None:
                    continue
                self.clock.update(reply["lamport"])
                if reply["term"] > self.term:
                    self.become_follower(reply["term"])
                    return
                if reply["vote_granted"]:
                    votes += 1
            if self.role == "candidate" and self.term == my_term and votes >= MAJORITY:
                self.become_leader(votes)
            elif self.role == "candidate":
                self.print_log(f"election failed with {votes} votes, will try again")

    def become_leader(self, votes):
        self.role = "leader"
        self.leader_id = NODE_ID
        self.print_log(f"*** became LEADER of term {self.term} with {votes} votes ***")
        # An empty "noop" entry lets the new leader commit entries left by older leaders.
        self.log.append({"term": self.term, "type": "noop", "lamport": self.clock.tick()})
        self.save()
        self.replication.start_as_leader()

        
    # ---------------- Part 3: voting (follower side) ----------------
    def handle_vote(self, req):
        with self.lock:
            self.clock.update(req["lamport"])
            if req["term"] > self.term:
                self.become_follower(req["term"])

            my_last = self.last_index()
            candidate_up_to_date = (req["last_term"] > self.term_at(my_last) or
                                    (req["last_term"] == self.term_at(my_last) and req["last_index"] >= my_last))
            not_voted_yet = self.voted_for in (None, req["candidate"])
            grant = req["term"] == self.term and not_voted_yet and candidate_up_to_date

            if grant:
                self.voted_for = req["candidate"]
                self.save()
                self.detector.reset_timer()
                self.print_log(f"voted for {req['candidate']} in term {self.term}")
            return {"term": self.term, "vote_granted": grant, "lamport": self.clock.tick()}

        
    # ---------------- Part 4: receiving log entries / heartbeats (follower side) ----------------
    def handle_append(self, req):
        with self.lock:
            self.clock.update(req["lamport"])
            if req["term"] < self.term:          # message from an old leader -> reject
                return {"term": self.term, "success": False, "lamport": self.clock.tick()}
            if req["term"] > self.term or self.role != "follower":
                self.become_follower(req["term"])
            if self.leader_id != req["leader"]:
                self.print_log(f"following leader {req['leader']}")
            self.leader_id = req["leader"]
            self.detector.heard_from_leader()

            # Our log must contain the entry just before the new ones, with the same term.
            prev = req["prev_index"]
            if prev > self.last_index() or self.term_at(prev) != req["prev_term"]:
                # ask the leader to start from an earlier point
                hint = min(prev, self.last_index() + 1)
                return {"term": self.term, "success": False, "hint": max(1, hint),
                        "lamport": self.clock.tick()}

            # Add the new entries. If an old uncommitted entry is in the way, remove it.
            index = prev
            for entry in req["entries"]:
                index += 1
                if index <= self.last_index() and self.term_at(index) != entry["term"]:
                    self.print_log(f"removing conflicting entries from index {index}")
                    del self.log[index - 1:]
                if index > self.last_index():
                    self.log.append(entry)
            if req["entries"]:
                self.save()

            if req["leader_commit"] > self.commit_index:
                self.commit_index = min(req["leader_commit"], index)
                self.apply_committed()
            return {"term": self.term, "success": True, "match_index": index,
                    "lamport": self.clock.tick()}

                    
    # ---------------- Part 5: commit rule (leader side) ----------------
    def update_commit_index(self, match_index):
        """Commit the newest entry that a majority of nodes have stored."""
        for n in range(self.last_index(), self.commit_index, -1):
            if self.term_at(n) != self.term:     # Raft rule: count only entries of our own term
                break
            copies = 1 + sum(1 for peer in PEERS if match_index[peer] >= n)
            if copies >= MAJORITY:
                self.commit_index = n
                self.apply_committed()
                break

    def apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            self.bookings.apply(self.last_applied, self.log[self.last_applied - 1])