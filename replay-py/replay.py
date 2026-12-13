#!/usr/bin/env python3
"""Replay events from the EVENTS stream using an ordered consumer.

Ordered consumers are ephemeral and read-only (no acks), so this never disturbs
the durable `processor` consumer. Examples:

  replay.py                         # everything, then keep following
  replay.py --from-seq 10 --no-follow
  replay.py --since 15m --subject 'evt.*.inventory.>'

Connects with the admin NKey, so it sees every user's events.
"""
import argparse
import asyncio
import json
import os
import re
from datetime import datetime, timedelta, timezone

import nats
from nats.js.api import ConsumerConfig, DeliverPolicy


def parse_duration(s: str) -> timedelta:
    m = re.fullmatch(r"(\d+)([smhd])", s)
    if not m:
        raise argparse.ArgumentTypeError("use e.g. 30s, 15m, 2h, 1d")
    return timedelta(**{{"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}[m[2]]: int(m[1])})


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url", default=os.getenv("NATS_URL", "nats://127.0.0.1:4222"))
    p.add_argument("--nkey", default=os.getenv("NATS_NKEY", "../secrets/admin.nk"), help="NKey seed file")
    p.add_argument("--subject", default="evt.>")
    p.add_argument("--from-seq", type=int)
    p.add_argument("--since", type=parse_duration)
    p.add_argument("--no-follow", action="store_true", help="exit after reaching the end of the stream")
    args = p.parse_args()

    cfg = ConsumerConfig(filter_subject=args.subject)
    if args.from_seq:
        cfg.deliver_policy, cfg.opt_start_seq = DeliverPolicy.BY_START_SEQUENCE, args.from_seq
    elif args.since:
        cfg.deliver_policy = DeliverPolicy.BY_START_TIME
        cfg.opt_start_time = (datetime.now(timezone.utc) - args.since).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    nc = await nats.connect(args.url, name="replay-py", nkeys_seed=args.nkey)
    js = nc.jetstream()

    # ordered_consumer=True: server-side flow control, auto-recreated on gaps, no acks.
    sub = await js.subscribe(args.subject, stream="EVENTS", config=cfg, ordered_consumer=True)

    try:
        while True:
            try:
                msg = await sub.next_msg(timeout=2 if args.no_follow else None)
            except nats.errors.TimeoutError:
                break  # idle for 2s: treat as caught up
            meta = msg.metadata
            body = json.loads(msg.data)
            print(f"#{meta.sequence.stream:<5} {meta.timestamp:%H:%M:%S.%f} {msg.subject:<24} {json.dumps(body)}")
    except KeyboardInterrupt:
        pass
    finally:
        await sub.unsubscribe()
        await nc.drain()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
