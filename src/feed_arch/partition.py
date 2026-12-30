"""Stable partition routing."""
import hashlib

class PartitionRouter:
    def __init__(self, partitions: int):
        if partitions < 1:
            raise ValueError("partitions must be >= 1")
        self.partitions = partitions

    def partition_for(self, event_key: str) -> int:
        digest = hashlib.sha256(event_key.encode("utf-8")).digest()
        return int.from_bytes(digest[:8], "big") % self.partitions
