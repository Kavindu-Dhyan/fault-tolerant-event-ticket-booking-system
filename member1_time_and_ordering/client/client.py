"""
MEMBER 1 - TIME AND ORDERING (client communication part)

Client structure and node communication:
  - Created the BookingClient class.
  - Stores the URLs of available server nodes.
  - Displays the available nodes.
  - Sends HTTP GET requests to the /status endpoint.
  - Returns the node's JSON response when successful.
  - Handles connection errors and unavailable nodes safely.
"""
import requests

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