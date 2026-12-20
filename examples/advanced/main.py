"""Run a nested workflow or hold a replica open for heartbeat observation."""

import argparse
import asyncio
import json
from dataclasses import asdict
from time import sleep
from uuid import uuid4

from dixguard import Supervisor

from .sh import instrument


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hold", type=float, default=0, help="Seconds to keep heartbeats running")
    parser.add_argument("--heartbeat-interval", type=float, default=15)
    options = parser.parse_args()
    with Supervisor(heartbeat_interval=options.heartbeat_interval, environment="demo") as sdk:
        if not {"heartbeat", "spans"} <= sdk.capabilities:
            raise RuntimeError("The advanced demo needs a protocol 2 backend")
        report = instrument(sdk)
        traces: list[str] = []
        for fail in (False, True):
            with sdk.workflow(f"demo-{uuid4().hex}"):
                context = sdk.trace_context()
                assert context is not None
                traces.append(context.trace_id)
                try:
                    asyncio.run(report(fail))
                except TimeoutError:
                    if not fail:
                        raise
        if not sdk.flush(15):
            raise RuntimeError("Telemetry flush timed out")
        stats = sdk.telemetry_stats
        if stats.dropped or stats.undelivered or stats.pending:
            raise RuntimeError(f"Telemetry loss: {stats}")
        print(
            json.dumps(
                {
                    "runtime_id": sdk.runtime_id,
                    "project_id": sdk.project_id,
                    "trace_ids": traces,
                    "stats": asdict(stats),
                }
            ),
            flush=True,
        )
        if options.hold > 0:
            sleep(options.hold)
    heartbeat = sdk.heartbeat_stats
    if not heartbeat or not heartbeat.stop_acknowledged:
        raise RuntimeError("Runtime stop was not acknowledged")


if __name__ == "__main__":
    main()
