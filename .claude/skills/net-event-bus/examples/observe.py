"""What the drop counters actually tell you (Python).

Run: python observe.py

THE POINT OF THIS FILE, AND IT IS NOT WHAT YOU EXPECT.

The usual advice — "backpressure is silent, so watch events_dropped" — is wrong
for the one mode where it matters most, and that mode is the default.

events_dropped sits at the **producer boundary**: it counts what the bus refused
from you, not what was lost after it was accepted.

  - drop_oldest (the default) evicts to make room, so publish always succeeds
    and events_dropped never moves. The loss shows only in events_evicted.
  - drop_newest and fail_producer refuse the producer instead, so the count
    publish_batch() returns and events_dropped both see it.

The exact counts vary between runs and between bindings — the drain worker
races the producer. The shape is what matters, not the numbers. One publish()
at a time is slower than the drain worker, so nothing is lost that way; it takes
a batch to overrun the buffer.
"""

from dataclasses import dataclass

from net_sdk import NetNode


@dataclass
class Tick:
    seq: int


def measure(mode: str) -> None:
    # buffer_capacity must be a power of two and >= 1024 — both enforced at
    # construction, and neither is caught by a type checker.
    with NetNode(shards=1, buffer_capacity=1024, backpressure=mode) as node:
        ch = node.channel("ticks", Tick)
        ch.publish_batch([Tick(seq=seq) for seq in range(20_000)])

        stats = node.stats()
        print(
            f"{mode:<14} ingested={stats.events_ingested:<6} "
            f"dropped={stats.events_dropped:<6} evicted={stats.events_evicted}"
        )


def main() -> None:
    print("20,000 events into a 1024-slot buffer, nothing consuming:\n")
    for mode in ("drop_oldest", "drop_newest", "fail_producer"):
        measure(mode)
    print("\ndrop_oldest tells the producer nothing — and it is the default.")
    print("Watch evicted. The other two refuse, so the producer sees it too.")


if __name__ == "__main__":
    main()
