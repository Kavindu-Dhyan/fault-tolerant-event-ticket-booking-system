"""
Runs the 5 fault tests from the assignment and MEASURES the results.
The cluster must be running (docker compose up -d). Results go to results/results.md

    python scripts/run_tests.py          all tests
    python scripts/run_tests.py 1 4      only tests 1 and 4

  1  Kill the leader while clients are booking
  2  Partition the network into majority and minority, then heal
  3  Skew one node's clock by 5 seconds (with clock sync off and on)
  4  Restart the failed node and watch it catch up
  5  Two clients book the same seat at the same time

Shared helpers: Member 4.  Each member writes the test for their own role:
  Member 1 -> test 3,  Member 2 -> test 2,  Member 3 -> tests 1 and 4,  Member 4 -> test 5
"""
import os
import random
import sys
import threading
import time
import uuid

import requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "client"))
from client import BookingClient                                             # noqa: E402
from faults import NODES, find_leader, get_status, heal, kill, partition, restart, send  # noqa: E402

report = []
TESTS = {}            # each member's section adds its test here


def say(text=""):
    print(text)
    report.append(text)


def history(node):
    return requests.get(NODES[node] + "/history", timeout=3).json()


def random_seat():
    return f"{random.choice('ABCDEFGHIJ')}{random.randint(1, 50)}"


def wait_for_new_leader(not_these, min_term):
    """Return (leader, seconds waited) once a node outside `not_these` leads a term >= min_term."""
    start = time.time()
    while time.time() - start < 15:
        for node in NODES:
            s = None if node in not_these else get_status(node)
            if s and s["role"] == "leader" and s["term"] >= min_term:
                return node, time.time() - start
        time.sleep(0.05)
    return None, None


def seat_sold_twice(entries):
    """Replay the history: was any seat booked while someone already had it?"""
    owner, errors = {}, 0
    for e in entries:
        if e["status"] != "ok":
            continue
        if e["op"] == "book":
            errors += e["seat"] in owner
            owner[e["seat"]] = e["customer"]
        else:
            owner.pop(e["seat"], None)
    return errors


class Load:
    """3 clients booking (and sometimes cancelling) in the background."""

    def __init__(self, tag):
        self.tag = tag
        self.running = True
        self.results = []           # (time, ok, request_id, node)
        self.threads = [threading.Thread(target=self.client, args=(i,)) for i in range(3)]

    def client(self, i):
        c = BookingClient(f"{self.tag}c{i}", f"logs/{self.tag}-client{i}.csv", quiet=True)
        mine = []
        while self.running:
            rid = f"{self.tag}-{uuid.uuid4().hex[:8]}"
            if mine and random.random() < 0.5:
                reply = c.booking("cancel", mine.pop(), request_id=rid)
            else:
                seat = random_seat()
                reply = c.booking("book", seat, request_id=rid)
                if reply.get("status") == "ok":
                    mine.append(seat)
            self.results.append((time.time(), reply["ok"], rid, c.leader))
            time.sleep(0.05)

    def start(self):
        for t in self.threads:
            t.start()
        return self

    def stop(self):
        self.running = False
        for t in self.threads:
            t.join()

    def longest_gap(self, after):
        times = sorted(r[0] for r in self.results if r[1] and r[0] >= after)
        return max((b - a for a, b in zip(times, times[1:])), default=0)


def check(load, node):
    """Lost = confirmed to a client but missing from the history. Duplicated = applied twice."""
    entries = history(node)
    ids = [e["request_id"] for e in entries]
    confirmed = {r[2] for r in load.results if r[1]}
    lost = len(confirmed - set(ids))
    duplicated = len(ids) - len(set(ids))
    return len(confirmed), lost, duplicated, seat_sold_twice(entries)


def all_same(nodes):
    copies = [[e["request_id"] for e in history(n)] for n in nodes]
    return all(c == copies[0] for c in copies)


# ===== MEMBER 2 SECTION START: test 2 (consensus under partition) =====
def test2():
    say("\n## Test 2: partition into majority and minority, then heal")
    leader = find_leader()
    others = [n for n in NODES if n != leader]
    minority, majority = [leader, others[0]], others[1:]
    term = get_status(leader)["term"]
    load = Load("t2").start()
    time.sleep(3)
    cut_time = time.time()
    partition(minority, majority)
    new_leader, took = wait_for_new_leader(minority, term + 1)
    time.sleep(5)
    old_read = requests.get(NODES[leader] + "/seats", timeout=3).json()
    old_copy = requests.get(NODES[leader] + "/seats", params={"stale": 1}, timeout=3).json()
    new_copy = requests.get(NODES[new_leader] + "/seats", timeout=3).json()
    minority_ok = sum(1 for r in load.results if r[1] and r[0] > cut_time + 0.5 and r[3] in minority)
    heal()
    start = time.time()
    while time.time() - start < 20:
        st = [get_status(n) for n in NODES]
        if all(st) and len({s["last_applied"] for s in st}) == 1:
            break
        time.sleep(0.05)
    synced = time.time() - start
    load.stop()
    time.sleep(1)
    confirmed, lost, dup, twice = check(load, new_leader)
    say(f"- minority {minority} (has the old leader), majority {majority}")
    say(f"- majority elected new leader {new_leader} after **{took:.2f} s**")
    say(f"- requests confirmed by the minority side during the partition: **{minority_ok}**")
    say(f"- normal read on old leader: `{old_read.get('error')}`; its own (stale) copy shows "
        f"{old_copy['free_count']} free seats, the real number is {new_copy.get('free_count')}")
    say(f"- longest time clients saw no successful request: {load.longest_gap(cut_time - 1):.2f} s")
    say(f"- after healing, all 5 nodes were in sync after **{synced:.2f} s**; "
        f"old leader is now {get_status(leader)['role']}")
    say(f"- confirmed: {confirmed}, lost: **{lost}**, applied twice: **{dup}**, seats sold twice: **{twice}**, "
        f"all 5 histories identical: **{all_same(list(NODES))}**")


TESTS["2"] = test2
# ===== MEMBER 2 SECTION END =====

# ===== new test sections are pasted ABOVE this line =====


if __name__ == "__main__":
    chosen = sys.argv[1:] or list(TESTS)
    for node in NODES:                  # start from a clean state: all nodes up, no faults
        if not get_status(node):
            restart(node)
    time.sleep(3)
    heal()
    for node in NODES:
        send(node, "/fault/clock", {"sync": True, "skew": 0})
    wait_for_new_leader([], 0)
    say(f"# Fault test results ({time.strftime('%Y-%m-%d %H:%M')})")
    for key in ["1", "4", "2", "3", "5"]:
        if key in chosen and key in TESTS:
            TESTS[key]()
    os.makedirs(os.path.join(HERE, "..", "results"), exist_ok=True)
    with open(os.path.join(HERE, "..", "results", "results.md"), "w") as f:
        f.write("\n".join(report) + "\n")
    print("\nsaved to results/results.md")
