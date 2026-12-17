from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, Sequence

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

os.environ["GOALBOT_LIBRARY_MODE"] = "1"

import NanoTest as bot
from shadow_ml import (
    collect_scored_examples_from_nn_predictions,
    fit_shadow_nn_policy,
    save_model,
    summarize_policy_artifact,
)


def _normalized_path(path: os.PathLike[str] | str) -> str:
    return os.path.normcase(os.path.realpath(os.path.abspath(os.fspath(path))))


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Fit shadow-only NN publish policies (max hit-rate and "
            "hit/volume balance) from the NN prediction journal + outcomes."
        )
    )
    parser.add_argument(
        "--predictions",
        default=bot.SHADOW_ML_NN_PREDICTIONS_FILE,
        help="NN prediction journal path",
    )
    parser.add_argument(
        "--reconcile-db",
        default=None,
        help="observation reconcile sqlite (default: history path + .reconcile.sqlite3)",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="policy artifact output path",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="fit and print summary without writing the artifact",
    )
    args = parser.parse_args(argv)
    output = args.output or Path(bot.SHADOW_NN_POLICY_FILE)
    reconcile_db = args.reconcile_db or bot._observation_reconcile_index_path(
        bot.OBSERVATION_HISTORY_FILE
    )

    examples = collect_scored_examples_from_nn_predictions(
        args.predictions,
        reconcile_db_path=reconcile_db,
    )
    artifact = fit_shadow_nn_policy(
        examples,
        config=bot._shadow_nn_policy_config(),
        now=datetime.now(timezone.utc),
        source={
            "predictions_file": _normalized_path(args.predictions),
            "reconcile_db": _normalized_path(reconcile_db),
        },
    )
    summary = summarize_policy_artifact(artifact)
    print(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True))
    if args.dry_run:
        return 0
    save_model(output, artifact)
    print(f"wrote {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
