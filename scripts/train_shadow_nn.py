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

from shadow_ml.worker_runtime import apply_worker_memory_limit

_WORKER_MEMORY_LIMIT_MB = apply_worker_memory_limit()

import NanoTest as bot
from shadow_ml import save_model, train_shadow_nn_model


def _normalized_path(path: os.PathLike[str] | str) -> str:
    return os.path.normcase(os.path.realpath(os.path.abspath(os.fspath(path))))


def _assert_safe_output(input_path: str, output: Path) -> None:
    protected = {_normalized_path(input_path)}
    protected.update(
        _normalized_path(path)
        for path in bot._observation_history_paths(input_path)
    )
    protected.update(
        {
            _normalized_path(bot.SHADOW_ML_PREDICTIONS_FILE),
            _normalized_path(bot.SHADOW_ML_ROLLING_PREDICTIONS_FILE),
            _normalized_path(bot.SHADOW_ML_NN_PREDICTIONS_FILE),
            _normalized_path(bot.SHADOW_NN_POLICY_JOURNAL_FILE),
            _normalized_path(bot.SHADOW_ML_MODEL_FILE),
            _normalized_path(bot.SHADOW_ML_ROLLING_MODEL_FILE),
            _normalized_path(bot.SHADOW_ML_NN_MODEL_FILE),
            _normalized_path(bot.SHADOW_NN_POLICY_FILE),
        }
    )
    if _normalized_path(output) in protected:
        raise ValueError(
            "model output cannot replace the observation journal or an archive"
        )


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Train the strictly shadow-only residual MLP challenger from joined "
            "decision_pipeline observations."
        )
    )
    parser.add_argument("--input", default=bot.OBSERVATION_HISTORY_FILE)
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="train and print readiness without replacing the model artifact",
    )
    args = parser.parse_args(argv)
    output = args.output or Path(bot.SHADOW_ML_NN_MODEL_FILE)

    if not args.dry_run:
        try:
            _assert_safe_output(args.input, output)
        except ValueError as exc:
            parser.error(str(exc))

    train_now = datetime.now(timezone.utc)
    records, history_spool = bot.load_shadow_ml_training_history(
        args.input,
        lookback_days=float(bot.SHADOW_ML_NN_TRAIN_LOOKBACK_DAYS),
        now=train_now,
    )
    artifact = train_shadow_nn_model(
        records,
        config=bot._shadow_nn_config(),
        now=train_now,
        static_predictions_path=bot.SHADOW_ML_PREDICTIONS_FILE,
        rolling_predictions_path=bot.SHADOW_ML_ROLLING_PREDICTIONS_FILE,
        release_input_records=True,
    )
    written = False
    if not args.dry_run:
        save_model(output, artifact)
        written = True
    targets = artifact.get("targets") if isinstance(artifact.get("targets"), dict) else {}
    print(
        json.dumps(
            {
                "model_id": artifact.get("model_id"),
                "artifact_role": artifact.get("artifact_role"),
                "feature_profile": artifact.get("feature_profile"),
                "status": artifact.get("status"),
                "shadow_only": True,
                "production_applied": False,
                "written": written,
                "output": str(output.resolve()),
                "history_spool": history_spool,
                "worker_memory_limit_mb": _WORKER_MEMORY_LIMIT_MB,
                "targets": {
                    name: {
                        "trained": (payload or {}).get("trained"),
                        "status": (payload or {}).get("status"),
                    }
                    for name, payload in targets.items()
                    if isinstance(payload, dict)
                },
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())