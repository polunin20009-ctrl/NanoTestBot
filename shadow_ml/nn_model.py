"""Shadow-only residual MLP challenger (stdlib, no production apply).

Uses the same feature contract and training rows as the incumbent logistic
shadow model, but fits a tiny single-hidden-layer network on the residual
logit.  With zero output weights the network collapses to the production
probability baseline.
"""

from __future__ import annotations

import gc
import hashlib
import math
import os
import pickle
import tempfile
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

from . import model as core
from .ml_foundation import (
    ml_foundation_feature_values,
    ml_foundation_probability,
)

NN_ARTIFACT_TYPE = "shadow_ml_nn_model"
NN_ARTIFACT_ROLE = "nn_challenger"
NN_ALGORITHM_VERSION = "residual_mlp_stdlib_v2"
# Legacy profile kept readable so already-trained artifacts keep their bot-base
# residual until the next NN retrain writes the ML-foundation profile.
NN_FEATURE_PROFILE_LEGACY = "incumbent_plus_decision_v1"
NN_FEATURE_PROFILE = "incumbent_plus_ml_foundation_v1"
NN_TARGET_NAMES = ("next15", "to90", "publish")
PUBLISH_TARGET = "publish"
_PUBLISH_SKIP_KEYS = {
    "telegram",
    "outcome",
    "final_decision",
    "active_publication_allow",
    "publication_delivered",
    "send_ok",
    "message_id",
    "block_reason",
}


@dataclass(frozen=True)
class ShadowNNTrainingKnobs:
    """Architecture knobs kept separate from the frozen ShadowMLConfig."""

    hidden_size: int = 8
    hidden_l2: float = 0.02
    # Pure-Python full-batch Adam is slow on wide publish heads; keep the
    # first fit inside the isolated worker wall-clock budget on an 8 GiB host.
    max_epochs: int = 36
    convergence_patience: int = 5
    max_publish_extra_numeric: int = 48
    max_publish_extra_categorical: int = 16


def _flatten_decision_value(
    prefix: str,
    value: Any,
    numeric: Dict[str, float],
    categorical: Dict[str, str],
    *,
    depth: int = 0,
) -> None:
    if depth > 6 or prefix.endswith(".outcome") or prefix.endswith(".telegram"):
        return
    if isinstance(value, Mapping):
        for key, child in value.items():
            name = str(key or "").strip()
            if not name or name in _PUBLISH_SKIP_KEYS:
                continue
            child_prefix = f"{prefix}.{name}" if prefix else name
            _flatten_decision_value(
                child_prefix, child, numeric, categorical, depth=depth + 1
            )
        return
    if isinstance(value, bool):
        if prefix:
            numeric[prefix] = float(value)
        return
    number = core._finite_float(value)
    if number is not None:
        if prefix:
            numeric[prefix] = number
        return
    if isinstance(value, str) and prefix and 0 < len(value) <= 80:
        categorical[prefix] = value


def _cap_publish_extras(
    base_numeric: Mapping[str, float],
    base_categorical: Mapping[str, str],
    full_numeric: Mapping[str, float],
    full_categorical: Mapping[str, str],
    knobs: ShadowNNTrainingKnobs,
) -> tuple[Dict[str, float], Dict[str, str]]:
    """Keep incumbent features plus a deterministic publish-gate budget."""

    numeric = dict(base_numeric)
    categorical = dict(base_categorical)
    extra_numeric = sorted(
        key
        for key in full_numeric.keys()
        if key not in base_numeric
    )[: max(0, int(knobs.max_publish_extra_numeric))]
    extra_categorical = sorted(
        key
        for key in full_categorical.keys()
        if key not in base_categorical
    )[: max(0, int(knobs.max_publish_extra_categorical))]
    for key in extra_numeric:
        numeric[key] = float(full_numeric[key])
    for key in extra_categorical:
        categorical[key] = str(full_categorical[key])
    return numeric, categorical


def _uses_ml_foundation(artifact_or_profile: Any) -> bool:
    if isinstance(artifact_or_profile, Mapping):
        profile = str(artifact_or_profile.get("feature_profile") or "")
    else:
        profile = str(artifact_or_profile or "")
    return profile == NN_FEATURE_PROFILE


def _with_ml_foundation_features(
    numeric: Dict[str, float],
    categorical: Dict[str, str],
    record: Mapping[str, Any],
) -> tuple[Dict[str, float], Dict[str, str]]:
    ml_numeric, ml_categorical = ml_foundation_feature_values(record)
    merged_numeric = dict(numeric)
    merged_categorical = dict(categorical)
    merged_numeric.update(ml_numeric)
    merged_categorical.update(ml_categorical)
    # Keep bot pre-ML probabilities visible even when residual base is ML.
    probabilities = core._as_mapping(record.get("probabilities"))
    for key in (
        "pre_ml_prob_next_15",
        "pre_ml_prob_to90",
        "baseline_prob_next_15",
        "baseline_prob_to90",
    ):
        value = core._normalise_probability(probabilities.get(key))
        if value is not None:
            merged_numeric[f"bot.{key}"] = value * 100.0
    return merged_numeric, merged_categorical


def _publish_feature_values(
    record: Mapping[str, Any],
    knobs: Optional[ShadowNNTrainingKnobs] = None,
    *,
    include_ml_foundation: bool = True,
) -> tuple[Dict[str, float], Dict[str, str]]:
    """Incumbent live features plus frozen decision thresholds and gates.

    Production verdicts (`final_decision`, Telegram delivery) are excluded so
    the publish head cannot simply copy the live bot.
    """

    selected = knobs or ShadowNNTrainingKnobs()
    base_numeric, base_categorical = core._feature_values(record)
    if include_ml_foundation:
        # Keep ML foundation outside the capped decision-gate budget.
        base_numeric, base_categorical = _with_ml_foundation_features(
            base_numeric, base_categorical, record
        )
    numeric = dict(base_numeric)
    categorical = dict(base_categorical)
    for key in (
        "probabilities",
        "decision",
        "gates",
        "publication_policy",
        "channel_signal_filter",
        "legacy_selection_gates",
        "rescue",
        "rolling_ml_primary",
        "wide_research",
        "market_research",
    ):
        _flatten_decision_value(key, record.get(key), numeric, categorical)
    router = core._as_mapping(core._as_mapping(record.get("decision")).get("wide_research_router"))
    if router:
        _flatten_decision_value("router", router, numeric, categorical)
    return _cap_publish_extras(
        base_numeric,
        base_categorical,
        numeric,
        categorical,
        selected,
    )


def _nn_feature_values(
    record: Mapping[str, Any],
    target: str,
    knobs: Optional[ShadowNNTrainingKnobs] = None,
    *,
    include_ml_foundation: bool = True,
) -> tuple[Dict[str, float], Dict[str, str]]:
    if target == PUBLISH_TARGET:
        return _publish_feature_values(
            record,
            knobs=knobs,
            include_ml_foundation=include_ml_foundation,
        )
    numeric, categorical = core._feature_values(record)
    if include_ml_foundation:
        return _with_ml_foundation_features(numeric, categorical, record)
    return numeric, categorical


def _nn_base_probability(
    record: Mapping[str, Any],
    target: str,
    *,
    use_ml_foundation: bool = False,
) -> Optional[float]:
    sample_target = "to90" if target == PUBLISH_TARGET else target
    if use_ml_foundation:
        ml_probability = ml_foundation_probability(record, sample_target)
        if ml_probability is not None:
            return ml_probability
    return core._target_base_probability(record, sample_target)


def _nn_target_samples(
    eligible: Sequence[Mapping[str, Any]],
    target: str,
    knobs: Optional[ShadowNNTrainingKnobs] = None,
    *,
    use_ml_foundation: bool = True,
) -> List[Dict[str, Any]]:
    sample_target = "to90" if target == PUBLISH_TARGET else target
    selected = knobs or ShadowNNTrainingKnobs()
    samples: List[Dict[str, Any]] = []
    for item in eligible:
        record = core._as_mapping(item.get("record"))
        target_label = core._target_label(record, sample_target)
        base_probability = _nn_base_probability(
            record,
            target,
            use_ml_foundation=use_ml_foundation,
        )
        if target_label is None or base_probability is None:
            continue
        numeric, categorical = _nn_feature_values(
            record,
            target,
            knobs=selected,
            include_ml_foundation=use_ml_foundation,
        )
        samples.append(
            {
                "record_id": item["record_id"],
                "fixture_id": int(item["fixture_id"]),
                "timestamp": item["timestamp"],
                "label": int(target_label),
                "base_probability": float(base_probability),
                "quality_weight": core._target_quality_weight(record, sample_target),
                "numeric": numeric,
                "categorical": categorical,
            }
        )
    return samples


def _nn_label_field(target: str) -> str:
    if target == "next15":
        return "outcome.goal_within_15"
    if target == PUBLISH_TARGET:
        return "outcome.goal_to90_normal_time"
    return "outcome.goal_to90_normal_time"


def _mlp_hidden(
    vector: Sequence[float],
    model: Mapping[str, Any],
) -> List[float]:
    input_weights = model.get("input_weights") or []
    hidden_bias = model.get("hidden_bias") or []
    hidden: List[float] = []
    for row_index, row in enumerate(input_weights):
        score = float(hidden_bias[row_index] if row_index < len(hidden_bias) else 0.0)
        for col_index, weight in enumerate(row):
            if col_index < len(vector):
                score += float(weight) * float(vector[col_index])
        hidden.append(math.tanh(score))
    return hidden


def _mlp_residual(
    vector: Sequence[float],
    model: Mapping[str, Any],
) -> float:
    hidden = _mlp_hidden(vector, model)
    output_weights = list(model.get("output_weights") or [])
    residual = float(model.get("intercept") or 0.0)
    for index, activation in enumerate(hidden):
        if index < len(output_weights):
            residual += float(output_weights[index]) * activation
    return residual


def _mlp_probability(
    vector: Sequence[float],
    model: Mapping[str, Any],
    base_probability: float,
    epsilon: float,
) -> float:
    score = core._logit(base_probability, epsilon) + _mlp_residual(vector, model)
    return core._sigmoid(score)


def _zero_mlp_model(dimension: int, hidden_size: int) -> Dict[str, Any]:
    hidden = max(1, int(hidden_size))
    dim = max(0, int(dimension))
    return {
        "kind": "residual_mlp",
        "hidden_size": hidden,
        "input_weights": [[0.0] * dim for _ in range(hidden)],
        "hidden_bias": [0.0] * hidden,
        "output_weights": [0.0] * hidden,
        "intercept": 0.0,
    }


def _fit_residual_mlp(
    samples: Sequence[Mapping[str, Any]],
    vectors: Sequence[Sequence[float]],
    config: core.ShadowMLConfig,
    knobs: ShadowNNTrainingKnobs,
) -> Dict[str, Any]:
    if not vectors:
        return _zero_mlp_model(0, knobs.hidden_size)
    dimension = len(vectors[0])
    hidden_size = max(1, int(knobs.hidden_size))
    model = _zero_mlp_model(dimension, hidden_size)
    input_weights = [list(row) for row in model["input_weights"]]
    hidden_bias = list(model["hidden_bias"])
    output_weights = list(model["output_weights"])
    intercept = 0.0

    weights = core._fixture_weights(samples)
    total_weight = sum(weights) or 1.0
    beta1, beta2 = 0.9, 0.999
    adam_epsilon = 1e-8
    param_count = (
        hidden_size * dimension + hidden_size + hidden_size + 1
    )
    first_moment = [0.0] * param_count
    second_moment = [0.0] * param_count
    previous_loss: Optional[float] = None
    stable_epochs = 0
    epochs_completed = 0

    def _param_vector() -> List[float]:
        flat: List[float] = []
        for row in input_weights:
            flat.extend(float(value) for value in row)
        flat.extend(float(value) for value in hidden_bias)
        flat.extend(float(value) for value in output_weights)
        flat.append(float(intercept))
        return flat

    def _write_params(flat: Sequence[float]) -> None:
        nonlocal intercept
        cursor = 0
        for row_index in range(hidden_size):
            for col_index in range(dimension):
                input_weights[row_index][col_index] = float(flat[cursor])
                cursor += 1
        for index in range(hidden_size):
            hidden_bias[index] = float(flat[cursor])
            cursor += 1
        for index in range(hidden_size):
            output_weights[index] = float(flat[cursor])
            cursor += 1
        intercept = float(flat[cursor])

    max_epochs = max(1, int(knobs.max_epochs))
    convergence_patience = max(1, int(knobs.convergence_patience))
    for epoch in range(1, max_epochs + 1):
        grad_flat = [0.0] * param_count
        data_loss = 0.0
        for sample, vector, sample_weight in zip(samples, vectors, weights):
            base = float(sample["base_probability"])
            label = int(sample["label"])
            hidden_pre: List[float] = []
            hidden_act: List[float] = []
            for row_index in range(hidden_size):
                score = hidden_bias[row_index]
                for col_index, value in enumerate(vector):
                    score += input_weights[row_index][col_index] * float(value)
                hidden_pre.append(score)
                hidden_act.append(math.tanh(score))
            residual = intercept + sum(
                output_weights[i] * hidden_act[i] for i in range(hidden_size)
            )
            score = core._logit(base, config.probability_epsilon) + residual
            probability = core._sigmoid(score)
            error = (probability - label) * sample_weight
            d_score = error
            d_residual = d_score

            data_loss += sample_weight * (
                -(
                    label * math.log(core._clip_probability(probability, config.probability_epsilon))
                    + (1 - label)
                    * math.log1p(-core._clip_probability(probability, config.probability_epsilon))
                )
            )

            cursor = hidden_size * dimension + hidden_size + hidden_size
            grad_flat[cursor] += d_residual

            for out_index in range(hidden_size):
                grad_out = d_residual * hidden_act[out_index]
                grad_out += knobs.hidden_l2 * output_weights[out_index]
                grad_flat[hidden_size * dimension + hidden_size + out_index] += grad_out

                tanh_deriv = 1.0 - hidden_act[out_index] ** 2
                chain = d_residual * output_weights[out_index] * tanh_deriv
                grad_flat[hidden_size * dimension + out_index] += chain
                for col_index, value in enumerate(vector):
                    param_index = out_index * dimension + col_index
                    grad_flat[param_index] += chain * float(value)
                    grad_flat[param_index] += (
                        knobs.hidden_l2 * input_weights[out_index][col_index]
                    )

        for index in range(param_count):
            grad_flat[index] /= total_weight

        flat = _param_vector()
        loss = data_loss / total_weight
        loss += 0.5 * knobs.hidden_l2 * (
            sum(value * value for row in input_weights for value in row)
            + sum(value * value for value in output_weights)
        )

        correction1 = 1.0 - beta1**epoch
        correction2 = 1.0 - beta2**epoch
        updated: List[float] = []
        for index, grad in enumerate(grad_flat):
            first_moment[index] = beta1 * first_moment[index] + (1.0 - beta1) * grad
            second_moment[index] = (
                beta2 * second_moment[index] + (1.0 - beta2) * grad * grad
            )
            adjusted_first = first_moment[index] / correction1
            adjusted_second = second_moment[index] / correction2
            step = (
                config.learning_rate
                * adjusted_first
                / (math.sqrt(adjusted_second) + adam_epsilon)
            )
            updated.append(max(-12.0, min(12.0, flat[index] - step)))
        _write_params(updated)
        epochs_completed = epoch

        if previous_loss is not None and abs(previous_loss - loss) <= (
            config.convergence_tolerance * max(1.0, abs(previous_loss))
        ):
            stable_epochs += 1
            if stable_epochs >= convergence_patience:
                break
        else:
            stable_epochs = 0
        previous_loss = loss

    return {
        "kind": "residual_mlp",
        "hidden_size": hidden_size,
        "input_weights": input_weights,
        "hidden_bias": hidden_bias,
        "output_weights": output_weights,
        "intercept": float(intercept),
        "epochs_completed": epochs_completed,
        "final_objective": float(previous_loss) if previous_loss is not None else None,
        "hidden_l2": float(knobs.hidden_l2),
        "optimizer": "deterministic_full_batch_adam",
    }


def _predict_raw_samples_nn(
    samples: Sequence[Mapping[str, Any]],
    preprocessor: Mapping[str, Any],
    model: Mapping[str, Any],
    config: core.ShadowMLConfig,
) -> List[float]:
    probabilities: List[float] = []
    for sample in samples:
        vector = core._transform_features(
            core._as_mapping(sample.get("numeric")),
            core._as_mapping(sample.get("categorical")),
            preprocessor,
        )
        probabilities.append(
            _mlp_probability(
                vector,
                model,
                float(sample["base_probability"]),
                config.probability_epsilon,
            )
        )
    return probabilities


def _train_target_nn(
    target: str,
    samples: Sequence[Mapping[str, Any]],
    split: Mapping[str, Any],
    config: core.ShadowMLConfig,
    knobs: ShadowNNTrainingKnobs,
    training_summary: Mapping[str, Any],
) -> Dict[str, Any]:
    """Mirror logistic target training but fit the residual MLP."""

    partitions = {
        name: [
            sample
            for sample in samples
            if int(sample["fixture_id"]) in split[name]
        ]
        for name in ("train", "calibration", "holdout")
    }
    all_counts = core._class_fixture_counts(samples)
    train_counts = core._class_fixture_counts(partitions["train"])
    sample_timestamps = [
        sample["timestamp"]
        for sample in samples
        if isinstance(sample.get("timestamp"), datetime)
    ]
    target_span_days = (
        (max(sample_timestamps) - min(sample_timestamps)).total_seconds() / 86400.0
        if sample_timestamps
        else 0.0
    )
    candidate_reasons: List[str] = []
    if all_counts["fixtures"] < config.candidate_min_fixtures:
        candidate_reasons.append("candidate_min_fixtures")
    if train_counts["positive_fixtures"] < config.candidate_min_positive_fixtures:
        candidate_reasons.append("candidate_positive_class")
    if train_counts["negative_fixtures"] < config.candidate_min_negative_fixtures:
        candidate_reasons.append("candidate_negative_class")

    base_metrics = {
        name: core._metrics(
            partition,
            [float(sample["base_probability"]) for sample in partition],
            config.probability_epsilon,
        )
        for name, partition in partitions.items()
    }
    summary_quality = core._as_mapping(training_summary.get("data_quality"))
    next15_quality = dict(core._as_mapping(summary_quality.get("next15")))
    core_live_metrics = dict(
        core._as_mapping(summary_quality.get("core_live_metrics"))
    )
    result: Dict[str, Any] = {
        "target": target,
        "label_field": _nn_label_field(target),
        "production_applied": False,
        "trained": False,
        "status": "collecting",
        "readiness_reasons": list(candidate_reasons),
        "counts": {
            "all": all_counts,
            "span_days": round(target_span_days, 6),
            **{
                name: core._class_fixture_counts(partition)
                for name, partition in partitions.items()
            },
        },
        "metrics": {
            name: {"baseline": base_metrics[name], "candidate": None}
            for name in partitions
        },
        "data_quality": {
            "next15": next15_quality,
            "core_live_metrics": core_live_metrics,
        },
        "preprocessor": None,
        "model": None,
        "calibration": {
            "status": "identity",
            "reason": "model_not_trained",
            "slope": 1.0,
            "intercept": 0.0,
        },
    }
    if candidate_reasons:
        return result

    preprocessor = core._fit_preprocessor(partitions["train"], config)
    train_vectors = [
        core._transform_features(
            core._as_mapping(sample.get("numeric")),
            core._as_mapping(sample.get("categorical")),
            preprocessor,
        )
        for sample in partitions["train"]
    ]
    model = _fit_residual_mlp(partitions["train"], train_vectors, config, knobs)
    calibration_raw = _predict_raw_samples_nn(
        partitions["calibration"], preprocessor, model, config
    )
    calibration = core._fit_platt(
        partitions["calibration"], calibration_raw, config
    )
    candidate_metrics: Dict[str, Any] = {}
    for name, partition in partitions.items():
        raw = _predict_raw_samples_nn(partition, preprocessor, model, config)
        calibrated = [
            core._apply_platt(probability, calibration, config.probability_epsilon)
            for probability in raw
        ]
        candidate_metrics[name] = core._metrics(
            partition, calibrated, config.probability_epsilon
        )
        result["metrics"][name]["candidate"] = candidate_metrics[name]

    readiness_reasons: List[str] = []
    if all_counts["fixtures"] < config.offline_ready_min_fixtures:
        readiness_reasons.append("offline_min_fixtures")
    if all_counts["rows"] < config.offline_ready_min_rows:
        readiness_reasons.append("offline_min_rows")
    if all_counts["positive_fixtures"] < config.offline_ready_min_class_fixtures:
        readiness_reasons.append("offline_positive_class_fixtures")
    if all_counts["negative_fixtures"] < config.offline_ready_min_class_fixtures:
        readiness_reasons.append("offline_negative_class_fixtures")
    if target_span_days < config.offline_ready_min_span_days:
        readiness_reasons.append("offline_min_span_days")
    calibration_counts = core._class_fixture_counts(partitions["calibration"])
    holdout_counts = core._class_fixture_counts(partitions["holdout"])
    if calibration_counts["fixtures"] < config.offline_ready_min_calibration_fixtures:
        readiness_reasons.append("offline_calibration_fixtures")
    if holdout_counts["fixtures"] < config.offline_ready_min_holdout_fixtures:
        readiness_reasons.append("offline_holdout_fixtures")
    for name, counts in (
        ("calibration", calibration_counts),
        ("holdout", holdout_counts),
    ):
        if counts["positive_fixtures"] < config.offline_ready_min_positive_fixtures:
            readiness_reasons.append(f"offline_{name}_positive_class")
        if counts["negative_fixtures"] < config.offline_ready_min_negative_fixtures:
            readiness_reasons.append(f"offline_{name}_negative_class")

    if target == "next15":
        unknown_fraction = core._finite_float(
            next15_quality.get("unknown_or_invalid_fraction")
        )
        if (
            unknown_fraction is None
            or unknown_fraction > config.offline_ready_max_next15_unknown_fraction
        ):
            readiness_reasons.append("offline_next15_unknown_fraction")

    core_availability = core._finite_float(
        core_live_metrics.get("required_availability_fraction")
    )
    if core_availability is None:
        core_availability = core._finite_float(
            core_live_metrics.get("availability_fraction")
        )
    if (
        core_availability is None
        or core_availability < config.offline_ready_min_core_availability
    ):
        readiness_reasons.append("offline_core_live_metric_availability")

    holdout_baseline = base_metrics["holdout"]
    holdout_candidate = candidate_metrics["holdout"]
    baseline_logloss = core._finite_float(holdout_baseline.get("log_loss"))
    candidate_logloss = core._finite_float(holdout_candidate.get("log_loss"))
    baseline_brier = core._finite_float(holdout_baseline.get("brier"))
    candidate_brier = core._finite_float(holdout_candidate.get("brier"))
    logloss_improvement = (
        baseline_logloss - candidate_logloss
        if baseline_logloss is not None and candidate_logloss is not None
        else None
    )
    brier_improvement = (
        baseline_brier - candidate_brier
        if baseline_brier is not None and candidate_brier is not None
        else None
    )
    if baseline_logloss is None or candidate_logloss is None:
        readiness_reasons.append("offline_holdout_metrics")
    elif (
        logloss_improvement is None
        or logloss_improvement < config.readiness_min_logloss_improvement
    ):
        readiness_reasons.append("offline_logloss_improvement")
    if baseline_brier is None or candidate_brier is None:
        if "offline_holdout_metrics" not in readiness_reasons:
            readiness_reasons.append("offline_holdout_metrics")
    elif (
        brier_improvement is None
        or brier_improvement < config.readiness_min_brier_improvement
    ):
        readiness_reasons.append("offline_brier_improvement")

    result.update(
        {
            "trained": True,
            "status": "offline_ready" if not readiness_reasons else "collecting",
            "readiness_reasons": readiness_reasons,
            "preprocessor": preprocessor,
            "model": model,
            "calibration": calibration,
            "holdout_improvement": {
                "log_loss": (
                    round(logloss_improvement, 9)
                    if logloss_improvement is not None
                    else None
                ),
                "brier": (
                    round(brier_improvement, 9)
                    if brier_improvement is not None
                    else None
                ),
            },
        }
    )
    return result


def _trim_nn_training_memory() -> None:
    """Collect cycles and, on Linux, return free heap pages to the OS.

    The isolated worker is capped by address space, so a successful ``gc``
    that leaves RSS high can still make the next allocation fail.
    """

    gc.collect()
    try:
        import ctypes

        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except (AttributeError, OSError):
        return


def _release_nn_training_payloads(
    *,
    records: Iterable[Mapping[str, Any]],
    raw_records: List[Mapping[str, Any]],
    materialized: List[Dict[str, Any]],
    eligible: List[Dict[str, Any]],
    release_input_records: bool,
) -> None:
    """Drop observation payloads once compact per-target samples exist.

    The isolated NN worker is capped near 2560 MiB. Keeping the joined history,
    the ML-foundation copies, and the eligible wrappers alive while dense
    feature matrices are built is what previously exhausted that cap.
    """

    materialized.clear()
    eligible.clear()
    if raw_records is not records:
        raw_records.clear()
    if release_input_records and isinstance(records, list):
        records.clear()
    _trim_nn_training_memory()


def _spill_nn_target_samples(
    directory: str,
    target: str,
    samples: List[Dict[str, Any]],
) -> str:
    path = os.path.join(directory, f"{target}.pkl")
    with open(path, "wb") as handle:
        pickle.dump(samples, handle, protocol=pickle.HIGHEST_PROTOCOL)
    return path


def _load_nn_target_samples(path: str) -> List[Dict[str, Any]]:
    with open(path, "rb") as handle:
        payload = pickle.load(handle)
    if not isinstance(payload, list):
        raise TypeError("NN sample spill must contain a list")
    return payload


def train_shadow_nn_model(
    records: Iterable[Mapping[str, Any]],
    config: Optional[core.ShadowMLConfig] = None,
    knobs: Optional[ShadowNNTrainingKnobs] = None,
    now: Any = None,
    *,
    static_predictions_path: Optional[str] = None,
    rolling_predictions_path: Optional[str] = None,
    release_input_records: bool = False,
) -> Dict[str, Any]:
    """Train next15, to90, and shadow publish heads from joined observations."""

    selected_config = config or core.ShadowMLConfig()
    if not isinstance(selected_config, core.ShadowMLConfig):
        raise TypeError("config must be ShadowMLConfig or None")
    selected_knobs = knobs or ShadowNNTrainingKnobs()
    from .ml_foundation import enrich_records_with_ml_foundation

    raw_records = records if isinstance(records, list) else list(records)
    materialized = enrich_records_with_ml_foundation(
        raw_records,
        static_predictions_path=static_predictions_path,
        rolling_predictions_path=rolling_predictions_path,
    )
    summary = core.summarize_training_data(materialized)
    training_contract = core._as_mapping(summary.get("training_contract"))
    eligible = core._materialize_eligible(
        materialized,
        contract_key=str(training_contract.get("key") or "") or None,
    )
    split = core._split_fixture_groups(eligible, selected_config)
    split_metadata = core._split_metadata(split, eligible)
    created_at = core._normalise_now(now)
    targets: Dict[str, Any] = {}
    # Keep only one target's feature samples in RAM. Holding next15, to90, and
    # publish samples together already exceeds the 2560 MiB worker cap.
    with tempfile.TemporaryDirectory(prefix="shadow-nn-train-") as spill_dir:
        spilled_paths: Dict[str, str] = {}
        for target in NN_TARGET_NAMES:
            samples = _nn_target_samples(
                eligible, target, knobs=selected_knobs
            )
            spilled_paths[target] = _spill_nn_target_samples(
                spill_dir, target, samples
            )
            del samples
            _trim_nn_training_memory()
        _release_nn_training_payloads(
            records=records,
            raw_records=raw_records,
            materialized=materialized,
            eligible=eligible,
            release_input_records=release_input_records,
        )
        for target in NN_TARGET_NAMES:
            samples = _load_nn_target_samples(spilled_paths[target])
            targets[target] = _train_target_nn(
                target,
                samples,
                split,
                selected_config,
                selected_knobs,
                summary,
            )
            del samples
            _trim_nn_training_memory()
    artifact: Dict[str, Any] = {
        "artifact_type": NN_ARTIFACT_TYPE,
        "artifact_role": NN_ARTIFACT_ROLE,
        "feature_profile": NN_FEATURE_PROFILE,
        "schema_version": core.ARTIFACT_SCHEMA_VERSION,
        "algorithm_version": NN_ALGORITHM_VERSION,
        "feature_schema_version": core.FEATURE_SCHEMA_VERSION,
        "created_at_utc": core._iso_utc(created_at),
        "data_cutoff_utc": summary.get("last_observation_utc"),
        "training_data_hash": summary.get("training_data_hash"),
        "training_contract": (
            {
                "key": str(training_contract.get("key") or ""),
                "payload": dict(core._as_mapping(training_contract.get("payload"))),
            }
            if training_contract
            else None
        ),
        "config": {**asdict(selected_config), **asdict(selected_knobs)},
        "training_summary": summary,
        "splits": split_metadata,
        "targets": targets,
        "status": (
            "offline_ready"
            if all(targets[name]["status"] == "offline_ready" for name in NN_TARGET_NAMES)
            else "collecting"
        ),
        "shadow_only": True,
        "production_applied": False,
        "foundation": {
            "mode": "bot_plus_ml",
            "residual_base_preference": [
                "rolling_primary",
                "rolling",
                "static",
                "bot_pre_ml",
            ],
            "keeps_bot_pre_ml_features": True,
        },
    }
    model_seed = hashlib.sha256(core._canonical_bytes(artifact)).hexdigest()[:20]
    artifact["model_id"] = f"shadow_ml_nn:{NN_ALGORITHM_VERSION}:{model_seed}"
    return core._with_checksum(artifact)


def predict_shadow_nn(
    artifact: Mapping[str, Any],
    observation: Mapping[str, Any],
) -> Dict[str, Any]:
    """Fail-safe inference for the NN challenger."""

    if not isinstance(artifact, Mapping):
        return core._invalid_prediction("invalid_artifact", "not_mapping")
    if (
        artifact.get("artifact_type") != NN_ARTIFACT_TYPE
        or artifact.get("artifact_role") != NN_ARTIFACT_ROLE
        or core._safe_int(artifact.get("schema_version")) != core.ARTIFACT_SCHEMA_VERSION
        or artifact.get("algorithm_version") != NN_ALGORITHM_VERSION
        or not core._checksum_valid(artifact)
    ):
        return core._invalid_prediction("invalid_artifact", "schema_or_checksum")
    if not isinstance(observation, Mapping):
        return core._invalid_prediction("invalid_observation", "not_mapping")

    training_contract = core._as_mapping(artifact.get("training_contract"))
    training_contract_key = str(training_contract.get("key") or "")
    any_trained_target = any(
        bool(core._as_mapping(target).get("trained"))
        for target in core._as_mapping(artifact.get("targets")).values()
    )
    if not training_contract_key and any_trained_target:
        return core._invalid_prediction("invalid_artifact", "missing_training_contract")
    if training_contract_key:
        observation_contract = core._feature_contract(observation)
        if str(observation_contract.get("key") or "") != training_contract_key:
            mismatch = core._invalid_prediction("invalid_observation")
            mismatch["reason"] = "feature_contract_mismatch"
            mismatch["expected_feature_contract"] = training_contract_key
            mismatch["actual_feature_contract"] = observation_contract.get("key")
            return mismatch

    config_payload = core._as_mapping(artifact.get("config"))
    try:
        probability_epsilon = float(
            config_payload.get("probability_epsilon")
            or core.ShadowMLConfig().probability_epsilon
        )
    except (TypeError, ValueError):
        probability_epsilon = core.ShadowMLConfig().probability_epsilon

    use_ml_foundation = _uses_ml_foundation(artifact)
    target_predictions: Dict[str, Any] = {}
    successful = 0
    trained_targets = 0
    for target in NN_TARGET_NAMES:
        target_artifact = core._as_mapping(
            core._as_mapping(artifact.get("targets")).get(target)
        )
        numeric, categorical = _nn_feature_values(
            observation,
            target,
            include_ml_foundation=use_ml_foundation,
        )
        base_probability = _nn_base_probability(
            observation,
            target,
            use_ml_foundation=use_ml_foundation,
        )
        if not bool(target_artifact.get("trained")):
            target_predictions[target] = {
                "status": "not_trained",
                "readiness_status": str(target_artifact.get("status") or "collecting"),
                "base_probability_pct": (
                    round(base_probability * 100.0, 6)
                    if base_probability is not None
                    else None
                ),
                "production_applied": False,
            }
            continue
        trained_targets += 1
        if base_probability is None:
            target_predictions[target] = {
                "status": "unavailable",
                "reason": "missing_base_probability",
                "readiness_status": str(target_artifact.get("status") or "collecting"),
                "production_applied": False,
            }
            continue
        preprocessor = core._as_mapping(target_artifact.get("preprocessor"))
        model = core._as_mapping(target_artifact.get("model"))
        if str(model.get("kind") or "") != "residual_mlp":
            target_predictions[target] = {
                "status": "invalid_model",
                "reason": "unexpected_model_kind",
                "readiness_status": str(target_artifact.get("status") or "collecting"),
                "production_applied": False,
            }
            continue
        feature_names = list(preprocessor.get("feature_names") or [])
        if not feature_names:
            target_predictions[target] = {
                "status": "invalid_model",
                "reason": "feature_dimension",
                "readiness_status": str(target_artifact.get("status") or "collecting"),
                "production_applied": False,
            }
            continue
        vector = core._transform_features(numeric, categorical, preprocessor)
        if len(vector) != len(feature_names):
            target_predictions[target] = {
                "status": "invalid_model",
                "reason": "transformed_dimension",
                "readiness_status": str(target_artifact.get("status") or "collecting"),
                "production_applied": False,
            }
            continue
        raw_probability = _mlp_probability(
            vector, model, base_probability, probability_epsilon
        )
        calibrated_probability = core._apply_platt(
            raw_probability,
            core._as_mapping(target_artifact.get("calibration")),
            probability_epsilon,
        )
        numeric_spec = core._as_mapping(preprocessor.get("numeric"))
        missing_count = sum(name not in numeric for name in numeric_spec)
        payload: Dict[str, Any] = {
            "status": "ok",
            "readiness_status": str(target_artifact.get("status") or "collecting"),
            "base_probability_pct": round(base_probability * 100.0, 6),
            "raw_probability_pct": round(raw_probability * 100.0, 6),
            "calibrated_probability_pct": round(calibrated_probability * 100.0, 6),
            "delta_pp": round((calibrated_probability - base_probability) * 100.0, 6),
            "missing_numeric_count": missing_count,
            "numeric_feature_count": len(numeric_spec),
            "missing_numeric_ratio": round(
                missing_count / max(1, len(numeric_spec)), 6
            ),
            "production_applied": False,
        }
        if target == PUBLISH_TARGET:
            payload["recommend_publish"] = bool(calibrated_probability >= 0.5)
        target_predictions[target] = payload
        successful += 1

    if successful == len(NN_TARGET_NAMES):
        status = "ok"
    elif successful:
        status = "partial"
    elif trained_targets:
        status = "unavailable"
    else:
        status = "not_trained"
    return {
        "status": status,
        "model_id": artifact.get("model_id"),
        "algorithm_version": artifact.get("algorithm_version"),
        "production_applied": False,
        "targets": target_predictions,
    }