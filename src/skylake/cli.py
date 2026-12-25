"""Single entry point for every service in the stack.

The whole project ships as *one* Docker image. Each compose service runs that image with
a different subcommand, which means one Dockerfile, one dependency set and one rebuild.
Later steps add ``stream``, ``batch`` and ``serve`` here.
"""

from __future__ import annotations

import argparse
import sys

from skylake.ingest.chaos import ChaosConfig


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="skylake")
    sub = parser.add_subparsers(dest="command", required=True)

    produce = sub.add_parser("produce", help="produce simulated observations to Kafka")
    produce.add_argument("--rate", type=float, default=20.0, help="records per second")
    produce.add_argument(
        "--duration", type=float, default=None, help="seconds to run (default: forever)"
    )
    produce.add_argument("--seed", type=int, default=42)
    produce.add_argument(
        "--chaos",
        action="store_true",
        help="inject malformed, duplicate, late and out-of-range records",
    )

    poll = sub.add_parser("poll", help="produce real observations from the Open-Meteo API")
    poll.add_argument("--interval", type=float, default=900.0, help="seconds between polls")
    poll.add_argument("--iterations", type=int, default=None)

    stream = sub.add_parser("stream-bronze", help="Kafka -> bronze Delta (Spark Streaming)")
    stream.add_argument(
        "--trigger",
        default="5 seconds",
        help="processing-time interval, or 'availableNow' to drain the topic and stop",
    )

    serve = sub.add_parser(
        "stream-serving", help="Kafka -> MongoDB (latest reading + 5-minute windows)"
    )
    serve.add_argument("--trigger", default="5 seconds")

    batch = sub.add_parser("batch", help="rebuild one day: bronze -> silver -> gold")
    batch.add_argument(
        "--date",
        required=True,
        help="the day to rebuild, YYYY-MM-DD. Re-running is safe and idempotent.",
    )

    recon = sub.add_parser(
        "reconcile", help="compare the speed layer against the batch layer for one day"
    )
    recon.add_argument(
        "--date", help="the day to reconcile, YYYY-MM-DD. Defaults to the newest in gold."
    )

    sub.add_parser("dimension", help="refresh the station dimension from the registry (SCD2)")

    maintain = sub.add_parser("maintain", help="compact the Delta tables (and optionally vacuum)")
    maintain.add_argument(
        "--vacuum",
        action="store_true",
        help="also delete superseded files past each table's retention. Irreversible.",
    )

    sub.add_parser("serve", help="the read API (FastAPI over DuckDB + Mongo)")

    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)

    # Imported lazily so that `--help` works without a Kafka client installed.
    from skylake.ingest import producer

    if args.command == "produce":
        producer.run(
            rate_per_sec=args.rate,
            duration_sec=args.duration,
            chaos=ChaosConfig() if args.chaos else ChaosConfig.disabled(),
            seed=args.seed,
        )
        return 0

    if args.command == "poll":
        producer.run_poll(interval_sec=args.interval, iterations=args.iterations)
        return 0

    if args.command == "stream-bronze":
        # Imported here, not at module scope: starting a JVM costs seconds, and
        # `skylake produce` has no business paying for Spark.
        from skylake.streaming import bronze_job

        bronze_job.run(trigger=args.trigger)
        return 0

    if args.command == "stream-serving":
        from skylake.streaming import serving

        serving.run(trigger=args.trigger)
        return 0

    if args.command == "batch":
        from datetime import date as _date

        from skylake.batch import jobs

        jobs.run(_date.fromisoformat(args.date))
        return 0

    if args.command == "reconcile":
        from datetime import date as _date

        from skylake.batch import reconcile as reconcile_job

        reconcile_job.run(_date.fromisoformat(args.date) if args.date else None)
        return 0

    if args.command == "dimension":
        from skylake.batch import dimension
        from skylake.common import spark as spark_common

        spark = spark_common.build_session("skylake-dimension")
        print(f"station dimension: {dimension.refresh(spark)} rows")
        return 0

    if args.command == "maintain":
        from skylake.batch import maintenance

        maintenance.run(do_vacuum=args.vacuum)
        return 0

    if args.command == "serve":
        from skylake.serving import api

        api.run()
        return 0

    raise AssertionError(f"unhandled command: {args.command}")


if __name__ == "__main__":
    sys.exit(main())
