"""Snapshot a subscription and seek it back, to redeliver messages that were already acknowledged.

snapshot <subscription> <name>                        keep the subscription's backlog and everything published later
seek <subscription> (--snapshot NAME | --time RFC3339)  move the subscription back to a snapshot or a time

API errors propagate (exit status 1). The scenarios reset the emulator first, so a name clash means misuse.
"""

import argparse
import json
from datetime import datetime

from google.cloud import pubsub_v1

from orders_demo.config import DLQ_INSPECT, project_id


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="replay", description="Snapshot a subscription and seek it back.")
    commands = parser.add_subparsers(dest="command", required=True)
    snapshot = commands.add_parser("snapshot")
    snapshot.add_argument("subscription", choices=sorted(DLQ_INSPECT))
    snapshot.add_argument("name")
    seek = commands.add_parser("seek")
    seek.add_argument("subscription", choices=sorted(DLQ_INSPECT))
    target = seek.add_mutually_exclusive_group(required=True)
    target.add_argument("--snapshot", metavar="NAME")
    target.add_argument("--time", metavar="RFC3339", type=datetime.fromisoformat)
    args = parser.parse_args(argv)

    project = project_id()
    with pubsub_v1.SubscriberClient() as subscriber:
        path = subscriber.subscription_path(project, args.subscription)
        if args.command == "snapshot":
            subscriber.create_snapshot(request={"name": subscriber.snapshot_path(project, args.name), "subscription": path})
            print(json.dumps({"snapshot": args.name, "subscription": args.subscription}))
        elif args.snapshot is not None:
            subscriber.seek(request={"subscription": path, "snapshot": subscriber.snapshot_path(project, args.snapshot)})
            print(json.dumps({"seek": args.subscription, "snapshot": args.snapshot}))
        else:
            subscriber.seek(request={"subscription": path, "time": args.time})
            print(json.dumps({"seek": args.subscription, "time": args.time.isoformat()}))


if __name__ == "__main__":
    main()
