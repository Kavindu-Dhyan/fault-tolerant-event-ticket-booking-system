"""
Settings shared by every part of the system.
Each node reads its own name and the addresses of the other nodes from environment variables (set in docker-compose.yml).
"""
import os

NODE_ID = os.environ.get("NODE_ID", "node1")
PORT = int(os.environ.get("PORT", 5000))
# Other nodes, e.g. "node2=http://node2:5000,node3=http://node3:5000"
PEERS = dict(p.split("=", 1) for p in os.environ.get("PEERS", "").split(",") if p)
DATA_DIR = os.environ.get("DATA_DIR", "data")

CLUSTER_SIZE = len(PEERS) + 1
MAJORITY = CLUSTER_SIZE // 2 + 1          # 3 out of 5

# Timing (seconds)
HEARTBEAT_INTERVAL = 0.2                  # leader -> followers
ELECTION_TIMEOUT = (1.0, 2.0)             # follower waits this long (random) before election
SUSPECT_AFTER = 1.0                       # leader marks a silent follower as suspected
CLOCK_SYNC_INTERVAL = 2.0                 # Berkeley clock sync round
MESSAGE_TIMEOUT = 0.5                     # node-to-node HTTP timeout
WRITE_TIMEOUT = 3.0                       # how long the leader waits for a majority

# The event we sell tickets for: rows A-J, seats 1-50  ->  "A1" ... "J50" (500 seats)
EVENT_NAME = "Campus Music Night"
SEATS = [f"{row}{n}" for row in "ABCDEFGHIJ" for n in range(1, 51)]
