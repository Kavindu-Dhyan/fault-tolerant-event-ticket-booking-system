"""
Sends messages between nodes (REST: HTTP + JSON).

Also holds the network fault switches used for fault injection:
  blocked    peers we pretend we cannot reach (network partition)
  delay_ms   extra delay before every message we send
  drop_rate  chance (0.0 - 1.0) that a message we send is lost

Every message has a HARD time limit (MESSAGE_TIMEOUT). The timeout inside `requests`
does not cover everything: on some computers (Docker Desktop on Windows/Mac) looking up
the name of a crashed container can take several seconds. Without a hard limit, an
election would wait for the dead leader's answer longer than the election timeout,
the next election would start on top of it, and no leader would ever win.
"""

import random
import threading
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

    def with_time_limit(self, send):
        """Run send() in a helper thread and give up after MESSAGE_TIMEOUT seconds."""
        answer = []

        def worker():
            try:
                answer.append(send().json())
            except Exception:
                pass                      # node down, refused, timed out or bad reply

        helper = threading.Thread(target=worker, daemon=True)
        helper.start()
        helper.join(MESSAGE_TIMEOUT)
        return answer[0] if answer else None

    def post(self, peer, path, data):
        """POST JSON to a peer. Returns the reply as a dict, or None if it failed."""
        if self.message_lost(peer):
            return None
        data["sender"] = NODE_ID
        return self.with_time_limit(
            lambda: requests.post(PEERS[peer] + path, json=data, timeout=MESSAGE_TIMEOUT))

    def get(self, peer, path):
        if self.message_lost(peer):
            return None
        return self.with_time_limit(
            lambda: requests.get(PEERS[peer] + path, params={"sender": NODE_ID},
                                 timeout=MESSAGE_TIMEOUT))
