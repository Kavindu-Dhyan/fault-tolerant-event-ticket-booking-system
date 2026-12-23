"""
MEMBER 3 - FAULT TOLERANCE (recovery part)

Saves the node's important state to a JSON file after every change:
the current term, who we voted for, and the log of bookings.
When a crashed node restarts it loads this file, so it remembers everything
it had and only needs to receive what it missed while it was down.
"""

import json
import os


class Storage:
    def __init__(self, data_dir, node_id):
        os.makedirs(data_dir, exist_ok=True)
        self.path = os.path.join(data_dir, f"{node_id}.json")

    def load(self):
        if not os.path.exists(self.path):
            return {"term": 0, "voted_for": None, "log": []}
        with open(self.path) as f:
            return json.load(f)

    def save(self, term, voted_for, log):
        # Write a temporary file first, then rename it.
        # If the node crashes while writing, the old file is still complete.
        temp_path = self.path + ".tmp"
        with open(temp_path, "w") as f:
            json.dump({"term": term, "voted_for": voted_for, "log": log}, f)
        os.replace(temp_path, self.path)
