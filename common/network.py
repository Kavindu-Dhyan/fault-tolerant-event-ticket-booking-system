"""
Sends messages between nodes (REST: HTTP + JSON).

Also holds the network fault switches used for fault injection:
  blocked    peers we pretend we cannot reach (network partition)
  delay_ms   extra delay before every message we send
  drop_rate  chance (0.0 - 1.0) that a message we send is lost
"""

import random
import time

import requests

from common.config import MESSAGE_TIMEOUT, NODE_ID, PEERS


class Network:
    def __init__(self):
        self.blocked = set()
        self.delay_ms = 0
        self.drop_rate = 0.0

    def message_lost(self, peer):
        if peer in self.blocked:
            return True
        if random.random() < self.drop_rate:
            return True
        if self.delay_ms:
            time.sleep(self.delay_ms / 1000)
        return False

    def post(self, peer, path, data):
        """POST JSON to a peer. Returns the reply as a dict, or None if it failed."""
        if self.message_lost(peer):
            return None
        data["sender"] = NODE_ID
        try:
            return requests.post(PEERS[peer] + path, json=data, timeout=MESSAGE_TIMEOUT).json()
        except Exception:
            return None

    def get(self, peer, path):
        if self.message_lost(peer):
            return None
        try:
            return requests.get(PEERS[peer] + path, params={"sender": NODE_ID},
                                timeout=MESSAGE_TIMEOUT).json()
        except Exception:
            return None
