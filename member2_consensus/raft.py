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