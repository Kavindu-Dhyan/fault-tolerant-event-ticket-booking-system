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

CSV request logging:
  - Records client requests in a CSV file.
  - Stores timestamps, operation types, node URLs and results.
  - Automatically creates the CSV file and header when needed.
  - Appends new request records without deleting previous records.

Booking and cancellation:
  - Implements the book() method to send booking requests to the leader.
  - Implements the cancel() method to send cancellation requests.
  - Uses the /book and /cancel HTTP POST endpoints.
  - Automatically discovers the leader before sending requests.
  - Logs booking and cancellation results in the CSV file.
  - Handles missing leaders and request failures safely.

Concurrent client load:
  - Supports multiple booking requests at the same time.
  - Uses ThreadPoolExecutor to manage concurrent requests.
  - Allows the number of worker threads to be configured.
  - Collects and displays the results of concurrent requests.
"""
import requests
import time
import csv
import os
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor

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

    def log_request(self, operation, node, result):
        log_file = "client_requests.csv"
        file_exists = os.path.isfile(log_file)

        with open(log_file, "a", newline="") as file:
            writer = csv.writer(file)

            if not file_exists:
                writer.writerow([
                    "timestamp",
                    "operation",
                    "node",
                    "result"
                ])

            writer.writerow([
                datetime.now().isoformat(),
                operation,
                node,
                result
            ])

    def book(self, seat):
        leader = self.find_leader_with_retries()

        if leader is None:
            self.log_request("BOOK", "None", "NO_LEADER")
            return None

        try:
            response = requests.post(
                f"{leader}/book",
                json={"seat": seat},
                timeout=3
            )

            response.raise_for_status()
            result = response.json()

            self.log_request("BOOK", leader, result)
            return result

        except requests.RequestException as error:
            self.log_request("BOOK", leader, "FAILED")
            print(f"Booking request failed: {error}")
            return None

    def cancel(self, seat):
        leader = self.find_leader_with_retries()

        if leader is None:
            self.log_request("CANCEL", "None", "NO_LEADER")
            return None

        try:
            response = requests.post(
                f"{leader}/cancel",
                json={"seat": seat},
                timeout=3
            )

            response.raise_for_status()
            result = response.json()

            self.log_request("CANCEL", leader, result)
            return result

        except requests.RequestException as error:
            self.log_request("CANCEL", leader, "FAILED")
            print(f"Cancellation request failed: {error}")
            return None

    def run_concurrent_bookings(self, seats, workers=5):
        print(f"Starting {len(seats)} concurrent booking requests...")

        with ThreadPoolExecutor(max_workers=workers) as executor:
            results = list(executor.map(self.book, seats))

        successful = sum(result is not None for result in results)

        print(f"Completed {len(seats)} requests.")
        print(f"Requests with responses: {successful}")

        return results