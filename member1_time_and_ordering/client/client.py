"""
MEMBER 1 - TIME AND ORDERING (client communication part)

Client structure and node communication:
  - Created the BookingClient class.
  - Stores the URLs of available server nodes.
  - Displays the available nodes.
  - Sends HTTP GET requests to the /status endpoint.
  - Returns the node's JSON response when successful.
  - Handles connection errors and unavailable nodes safely.

  Leader discovery and retries:
  - Checks node status to identify the current leader.
  - Skips nodes that cannot be reached.
  - Returns the leader's URL when found.
  - Retries leader discovery when no leader is available.
  - Returns None if no leader is found after all retries.
"""
import requests
import time

class BookingClient:
    def __init__(self, nodes):
        self.nodes = nodes

    def show_nodes(self):
        print("Available nodes:")
        for node in self.nodes:
            print(node)

    def get_node_status(self, node):
        try:
            response = requests.get(
                f"{node}/status",
                timeout=2
            )
            response.raise_for_status()
            return response.json()

        except requests.RequestException:
            return None

    def find_leader(self):
        for node in self.nodes:
            status = self.get_node_status(node)

            if status is None:
                continue

            if status.get("role") == "leader":
                return node

        return None

    def find_leader_with_retries(self, retries=5, delay=1):
        for attempt in range(retries):
            leader = self.find_leader()

            if leader is not None:
                return leader

            print(f"No leader found. Retry {attempt + 1}/{retries}")
            time.sleep(delay)

        return None