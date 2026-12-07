"""Print the busiest cards or devices from Redis: ``python -m streaming.show --entity device``.

A local inspection tool. It scans every key, so it is not for production use.
"""

from __future__ import annotations

import argparse

import redis

from streaming.features import DEFAULT_PREFIX, read_velocity


def main() -> None:
    p = argparse.ArgumentParser(description="Show live velocity features.")
    p.add_argument("--entity", choices=("card", "device"), default="device")
    p.add_argument("--top", type=int, default=10)
    p.add_argument("--redis", default="redis://localhost:6379/0")
    args = p.parse_args()

    client = redis.Redis.from_url(args.redis, decode_responses=True)
    other = "cards" if args.entity == "device" else "devices"
    rows = []
    for k in client.scan_iter(f"{DEFAULT_PREFIX}:{args.entity}:*", count=1000):
        newest = client.zrange(k, -1, -1, withscores=True)
        if newest:
            entity_id = k.rsplit(":", 1)[1]
            rows.append(
                (entity_id, read_velocity(client, args.entity, entity_id, int(newest[0][1])))
            )
    # Many cards on one device is the mule-ring signal; many payments is card testing.
    rows.sort(key=lambda r: (r[1][f"distinct_{other}_10m"], r[1]["count_10m"]), reverse=True)

    print(f"{len(rows)} {args.entity}s in Redis; values as of each one's latest payment")
    print(
        f"{args.entity:<20}{'pay 1m':>8}{'pay 10m':>9}{'pay 60m':>9}"
        f"{other + ' 10m':>13}{'EUR 10m':>11}"
    )
    for entity_id, f in rows[: args.top]:
        print(
            f"{entity_id:<20}{f['count_1m']:>8}{f['count_10m']:>9}{f['count_60m']:>9}"
            f"{f[f'distinct_{other}_10m']:>13}{f['amount_minor_10m'] / 100:>11.2f}"
        )


if __name__ == "__main__":
    main()
