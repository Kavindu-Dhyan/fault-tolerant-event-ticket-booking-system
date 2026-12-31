"""
Clock implementation for Member 1: Time and Ordering.
"""

import time


class Clock:
    """Provides physical and logical clock functionality."""

    def __init__(self, skew=0.0):
        self.skew = skew
        self.lamport = 0
        self.offset = 0.0

    def physical(self):
        """Return the physical time, including intentional clock skew."""
        return time.time() + self.skew

    def synced(self):
        """Return the current synchronised physical time."""
        return self.physical() + self.offset

    def tick(self):
        """Increment the Lamport clock for a local event."""
        self.lamport += 1
        return self.lamport

    def update(self, received_time):
        """Update the Lamport clock after receiving a remote event."""
        self.lamport = max(self.lamport, received_time) + 1
        return self.lamport

    def berkeley_sync(self, node_times):
        """Calculate clock corrections using the Berkeley algorithm."""
        if not valid_times:
            return self.offset

        if not node_times:
            return 0.0

        # Calculate the median time
        sorted_times = sorted(node_times)
        middle = len(sorted_times) // 2

        if len(sorted_times) % 2 == 0:
            median = (sorted_times[middle - 1] + sorted_times[middle]) / 2
        else:
            median = sorted_times[middle]

        # Ignore clocks more than 1 second from the median
        valid_times = [
            t for t in node_times
            if abs(t - median) <= 1.0
        ]

        # Calculate the average of valid clocks
        average = sum(valid_times) / len(valid_times)

        # Calculate and apply the correction
        self.offset += average - self.physical()

        return self.offset