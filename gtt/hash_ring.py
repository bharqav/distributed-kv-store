import hashlib
import bisect


def _hash_u64(value: str) -> int:
    digest = hashlib.sha256(value.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=False)


class ConsistentHashRing:
    def __init__(self, nodes: list[str], vnodes: int = 64) -> None:
        if not nodes:
            raise ValueError("at least one node required")
        if vnodes < 1:
            raise ValueError("vnodes must be >= 1")
        self.nodes = sorted(set(nodes))
        self.vnodes = vnodes
        self.tokens: list[int] = []
        self.owners: list[str] = []
        self._build()

    def _build(self) -> None:
        slots: list[tuple[int, str]] = []
        for node in self.nodes:
            for i in range(self.vnodes):
                token = _hash_u64(f"{node}#{i}")
                slots.append((token, node))
        slots.sort(key=lambda pair: pair[0])
        self.tokens = [t for t, _ in slots]
        self.owners = [n for _, n in slots]

    def owner(self, key: str) -> str:
        h = _hash_u64(key)
        idx = bisect.bisect_left(self.tokens, h)
        if idx == len(self.tokens):
            idx = 0
        return self.owners[idx]

    def owners_for(self, key: str, replication_factor: int) -> list[str]:
        if replication_factor < 1:
            raise ValueError("replication_factor must be >= 1")
        needed = min(replication_factor, len(self.nodes))
        h = _hash_u64(key)
        idx = bisect.bisect_left(self.tokens, h)
        if idx == len(self.tokens):
            idx = 0
        selected: list[str] = []
        seen: set[str] = set()
        cursor = idx
        while len(selected) < needed:
            node = self.owners[cursor]
            if node not in seen:
                selected.append(node)
                seen.add(node)
            cursor = (cursor + 1) % len(self.owners)
        return selected
