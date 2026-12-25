"""Rebuild the three auxiliary forests from an offline, labelled training split."""

import argparse
from datetime import datetime
from pathlib import Path

from dfoh.features.fit_paths import train as train

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--train", type=Path, required=True)
    parser.add_argument("--output-directory", type=Path, required=True)
    parser.add_argument(
        "--cutoff-utc",
        type=datetime.fromisoformat,
        required=True,
        help="Exclusive training data cutoff, e.g. 2024-04-15T00:00:00Z",
    )
    args = parser.parse_args()
    train(args.train, args.output_directory, args.cutoff_utc)
