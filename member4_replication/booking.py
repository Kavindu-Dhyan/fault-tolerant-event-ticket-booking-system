"""
MEMBER 4 - REPLICATION AND CONSISTENCY (the replicated booking data)

Every node keeps its own copy of the seat map. Every node applies the SAME committed
log entries in the SAME order, so every copy ends up identical.

Conflict handling:
  - Two customers booking the same seat at the same time: both requests go into the
    log in some order. The first one applied gets the seat, the second one is rejected
    ("seat already taken") - on every node. A seat can never be sold twice.
  - Every request has a unique request_id. If a client retries a request (for example
    after the leader crashed), it is only applied once (exactly-once booking).
"""
from common.config import SEATS


class BookingSystem:
    def __init__(self):
        self.seats = {seat: None for seat in SEATS}   # seat -> customer name (None = free)
        self.results = {}                             # request_id -> result
        self.history = []                             # every applied request, in order
        self.duplicates_ignored = 0

    def apply(self, index, entry):
        """Apply one committed log entry."""
        if entry["type"] == "noop":
            return
        request_id = entry["request_id"]
        if request_id in self.results:                # already applied -> ignore the copy
            self.duplicates_ignored += 1
            return

        seat, customer, op = entry["seat"], entry["customer"], entry["op"]
        if seat not in self.seats:
            status = "rejected: no such seat"
        elif op == "book" and self.seats[seat] is None:
            self.seats[seat] = customer
            status = "ok"
        elif op == "book":
            status = "rejected: seat already taken"
        elif op == "cancel" and self.seats[seat] == customer:
            self.seats[seat] = None
            status = "ok"
        elif op == "cancel":
            status = "rejected: not your booking"
        else:
            status = "rejected: invalid operation"

        self.results[request_id] = {"status": status, "seat": seat, "index": index,
                                    "lamport": entry["lamport"]}
        self.history.append({"index": index, "request_id": request_id, "op": op, "seat": seat,
                             "customer": customer, "status": status, "leader": entry["leader"],
                             "term": entry["term"], "lamport": entry["lamport"],
                             "raw_time": entry["raw_time"], "synced_time": entry["synced_time"]})

    def free_seats(self):
        return [seat for seat, owner in self.seats.items() if owner is None]
