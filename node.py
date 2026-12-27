"""
One node of the ticket booking cluster.

This file connects the four members' parts together and offers the REST API:
    member1_time/clock.py                   Lamport clock + Berkeley clock sync
    member2_consensus/raft.py               leader election + agreement (commit)
    member3_fault_tolerance/heartbeat.py    failure detection
    member3_fault_tolerance/storage.py      saving state to disk (recovery)
    member4_replication/replication.py      copying bookings to followers, strong reads
    member4_replication/booking.py          the seat map (same on every node)
    common/network.py                       messages between nodes + network faults

Run with:  python node.py     (settings come from environment variables, see common/config.py)
"""
import logging
import threading
import time

from flask import Flask, jsonify, request

from common.config import CLOCK_SYNC_INTERVAL, DATA_DIR, EVENT_NAME, NODE_ID, PEERS, PORT
from common.network import Network
from member1_time.clock import Clock
from member2_consensus.raft import Raft
from member3_fault_tolerance.heartbeat import FailureDetector
from member3_fault_tolerance.storage import Storage
from member4_replication.booking import BookingSystem
from member4_replication.replication import Replication


def log(message):
    """Print one log line: time, node, term, role, message."""
    state = f"t{raft.term} {raft.role}" if "raft" in globals() else "starting"
    print(f"{time.strftime('%H:%M:%S')} [{NODE_ID} {state}] {message}", flush=True)


# ---------------- create the parts and connect them ----------------
network = Network()
clock = Clock()
bookings = BookingSystem()
detector = FailureDetector(log)
raft = Raft(network, clock, Storage(DATA_DIR, NODE_ID), detector, bookings, log)
replication = Replication(raft, network, clock, detector, bookings)
detector.raft = raft
raft.replication = replication

app = Flask(__name__)
logging.getLogger("werkzeug").setLevel(logging.ERROR)     # hide Flask's request logs
background_tasks = [detector.run, replication.heartbeat_loop]   # started in __main__


def from_blocked_node():
    """During a partition we ignore messages from nodes on the other side."""
    sender = request.args.get("sender") or (request.get_json(silent=True) or {}).get("sender")
    return sender in network.blocked



# ================= Raft messages between nodes (Member 2) =================
@app.post("/vote")
def vote():
    if from_blocked_node():
        return jsonify(error="partitioned"), 503
    return jsonify(raft.handle_vote(request.json))


@app.post("/append")
def append():
    if from_blocked_node():
        return jsonify(error="partitioned"), 503
    return jsonify(raft.handle_append(request.json))


# ================= Status for the dashboard and tests =================
@app.get("/status")
def status():
    with raft.lock:
        return jsonify(
            node=NODE_ID, event=EVENT_NAME, role=raft.role, term=raft.term, leader=raft.leader_id,
            log_length=raft.last_index(), commit_index=raft.commit_index,
            last_applied=raft.last_applied, lamport=clock.lamport,
            clock_skew=clock.skew, clock_sync=clock.sync_on, sync_rounds=clock.sync_rounds,
            clock_error=round(clock.synced() - time.time(), 3),
            seats_sold=len(bookings.seats) - len(bookings.free_seats()),
            duplicates_ignored=bookings.duplicates_ignored,
            alive_peers=detector.alive_peers() if raft.role == "leader" else None,
            blocked=sorted(network.blocked), delay_ms=network.delay_ms, drop_rate=network.drop_rate)


# ===== MEMBER 4 SECTION START: client API =====
@app.post("/book")
def book():
    return handle_client_request("book")


@app.post("/cancel")
def cancel():
    return handle_client_request("cancel")


def handle_client_request(op):
    body = request.json
    entry = {"type": "booking", "op": op, "request_id": body["request_id"],
             "seat": body["seat"], "customer": body["customer"]}
    result = replication.submit(entry)
    return jsonify(result), (200 if result["ok"] else 503)


@app.get("/seats")
def seats():
    if request.args.get("stale"):
        free = bookings.free_seats()
        return jsonify(ok=True, stale=True, free_count=len(free), free=free,
                       booked={s: c for s, c in bookings.seats.items() if c})
    result = replication.read_seats()
    return jsonify(result), (200 if result["ok"] else 503)


@app.get("/history")
def history():
    with raft.lock:
        return jsonify(bookings.history)
# ===== MEMBER 4 SECTION END =====


# ===== Members 1, 3 and 4 paste their sections ABOVE this line =====


# ================= start everything =================
if __name__ == "__main__":
    log(f"starting on port {PORT}, peers: {', '.join(PEERS)}")
    for task in background_tasks:
        threading.Thread(target=task, daemon=True).start()
    app.run(host="0.0.0.0", port=PORT, threaded=True)