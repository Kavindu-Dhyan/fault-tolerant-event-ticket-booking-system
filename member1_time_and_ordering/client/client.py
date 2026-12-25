"""
Booking client for the fault-tolerant ticket booking system.
"""


class BookingClient:
    def __init__(self, nodes):
        self.nodes = nodes

    def show_nodes(self):
        print("Available nodes:")
        for node in self.nodes:
            print(node)