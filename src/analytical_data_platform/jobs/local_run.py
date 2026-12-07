"""Command-line arguments for a local job run. Airflow does not use this."""

import argparse
import json
import logging
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from analytical_data_platform.jobs.partitions import logical_date_from_ds, utc_today


def local_arguments(
    description: str,
    argv: Sequence[str] | None,
    *,
    show_frames: bool = False,
    full_refresh: bool = False,
) -> argparse.Namespace:
    """Parse a local run. The date defaults to today UTC."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--date",
        type=_date,
        default=None,
        help="Logical date, YYYY-MM-DD. Defaults to today UTC.",
    )
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--pipeline-id", default="local")
    if show_frames:
        parser.add_argument(
            "--show-frames",
            action="store_true",
            help="Log each transformation DataFrame. Leave this off for a regular load.",
        )
    if full_refresh:
        parser.add_argument(
            "--full-refresh",
            action="store_true",
            help=(
                "Delete fact_arr_observation and insert the current frame. "
                "The default run merges on observation_id."
            ),
        )
    args = parser.parse_args(argv)
    if args.date is None:
        args.date = utc_today()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    return args


def print_payload(payload: dict[str, object]) -> None:
    """Print job stats. The payload has paths and counts, not rows."""
    print(json.dumps(payload, indent=2))


def _date(value: str) -> datetime:
    try:
        return logical_date_from_ds(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
