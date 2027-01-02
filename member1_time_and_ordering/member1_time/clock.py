"""
Member 1: Time and Ordering (Lamport clock + Berkeley sync).
"""
import statistics
import threading
import time

OUTLIER_LIMIT = 1.0  # seconds: clocks further than this from the median are ignored


class Clock:
    def __init__(self):
        self.lock = threading.Lock()
        self.lamport = 0
        self.skew = 0.0       # injected clock error
        self.offset = 0.0     # Berkeley correction
        self.sync_on = True
        self.sync_rounds = 0

    # ---------------- Part 1: physical clock ----------------
    def physical(self):
        """This node's own wall clock, including any injected skew."""
        return time.time() + self.skew

    def synced(self):
        """Wall clock after the Berkeley correction."""
        if self.sync_on:
            return self.physical() + self.offset
        return self.physical()

    # ---------------- Part 2: Lamport clock ----------------
    def tick(self):
        """Call before sending a message or creating a booking."""
        with self.lock:
            self.lamport += 1
            return self.lamport

    def update(self, received):
        """Call when a message arrives with a Lamport time."""
        if received is None:
            return
        with self.lock:
            self.lamport = max(self.lamport, received) + 1

    # ---------------- Part 3: Berkeley sync (leader only) ----------------
    def berkeley_sync(self, network, peers):
        # How far ahead of the leader each node's clock is
        diffs = {"me": 0.0}
        for peer in peers:
            sent = self.physical()
            reply = network.get(peer, "/clock")
            received = self.physical()
            if reply:
                round_trip = received - sent
                diffs[peer] = reply["time"] + round_trip / 2 - received

        # Average the clocks that are close to the median
        median = statistics.median(diffs.values())
        good = [d for d in diffs.values() if abs(d - median) <= OUTLIER_LIMIT]
        average = sum(good) / len(good)

        # Correct this node, then tell the others
        self.offset = average
        for peer, d in diffs.items():
            if peer != "me":
                network.post(peer, "/clock/adjust", {"offset": average - d})
        self.sync_rounds += 1