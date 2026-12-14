"""Dagster steps for training, evaluating and registering Olist candidates."""

import csv
import errno
import hashlib
import json
import os
import shutil
import tempfile
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

import joblib
import numpy as np
from dagster import AssetMaterialization, MetadataValue, TableRecord, op
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import precision_recall_curve, precision_recall_fscore_support

from source import REVISION, checksum

FEATURES = ["promised_days", "same_state", "item_count", "items_value_brl",
            "freight_value_brl", "seller_delivered_count", "seller_late_rate"]
PARAMETERS = {"C": 1.0, "max_iter": 1000, "solver": "lbfgs"}


def read_split(filename, split):
    with open(filename, newline="") as stream:
        return [r for r in csv.DictReader(stream) if r["split"] == split]


def features(rows):
    return np.array([[float(r[col]) for col in FEATURES] for r in rows])


def model_root():
    return Path(os.environ["OLIST_MODEL_DIRECTORY"])


def registered(version_id):
    directory = model_root() / version_id
    manifest = json.loads((directory / "manifest.json").read_text())
    if manifest["version"] != version_id or checksum(directory / "model.joblib") != manifest["model_sha256"]:
        raise ValueError(f"Invalid registered candidate {version_id}")
    if checksum(directory / "pr_curve.svg") != manifest["pr_curve_sha256"]:
        raise ValueError(f"Invalid precision–recall curve for {version_id}")
    return manifest


@op
def train_candidate(context, filename: str):
    identity = {
        "dataset_sha256": checksum(Path(filename)), "source_revision": REVISION,
        "feature_version": "delivery-v1", "features": FEATURES, "parameters": PARAMETERS,
        "training_code_sha256": checksum(Path(__file__)),
        "packages": {p: version(p) for p in ("scikit-learn", "numpy", "scipy", "joblib")},
    }
    version_id = "delivery-" + hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()[:20]
    directory = model_root() / version_id
    if directory.exists():
        registered(version_id)
        model_file = directory / "model.joblib"
        context.log.info(f"Кандидат {version_id} уже зарегистрирован. Используем проверенный артефакт.")
    else:
        rows = read_split(filename, "train")
        estimator = Pipeline([("scale", StandardScaler()), ("risk", LogisticRegression(**PARAMETERS))])
        estimator.fit(features(rows), [int(r["late"]) for r in rows])
        model_file = Path(filename).with_name("model.joblib")
        joblib.dump(estimator, model_file)
        context.log.info(f"Обучен {version_id}: {len(rows)} строк train, семь признаков, естественная доля классов.")
    return {"csv": filename, "model": str(model_file), "version": version_id, "identity": identity}


def quality(rows, scores, threshold):
    labels = np.array([int(r["late"]) for r in rows])
    predicted = (scores >= threshold).astype(int)
    precision, recall, f1, support = precision_recall_fscore_support(
        labels, predicted, labels=[0, 1], zero_division=0,
    )
    return {name: {"precision": float(precision[i]), "recall": float(recall[i]),
                   "f1": float(f1[i]), "support": int(support[i])}
            for i, name in enumerate(("on_time", "late"))}


def choose_threshold(rows, scores):
    labels = np.array([int(r["late"]) for r in rows])
    precision, recall, thresholds = precision_recall_curve(labels, scores)
    f1 = np.divide(2 * precision[:-1] * recall[:-1], precision[:-1] + recall[:-1],
                   out=np.zeros_like(thresholds), where=(precision[:-1] + recall[:-1]) > 0)
    # For equal F1 choose the higher threshold, so fewer orders are flagged.
    best = max(range(len(thresholds)), key=lambda i: (f1[i], thresholds[i]))
    curve = [{"threshold": float(thresholds[i]), "precision": float(precision[i]),
              "recall": float(recall[i]), "f1": float(f1[i])}
             for i in range(len(thresholds))]
    return float(thresholds[best]), curve


def curve_svg(curve, threshold):
    width, height, margin = 640, 440, 55
    x = lambda value: margin + value * (width - 2 * margin)
    y = lambda value: height - margin - value * (height - 2 * margin)
    points = " ".join(f"{x(p['recall']):.1f},{y(p['precision']):.1f}" for p in curve)
    selected = next(p for p in curve if p["threshold"] == threshold)
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}">'
            '<rect width="100%" height="100%" fill="white"/>'
            f'<path d="M {margin} {margin} V {height-margin} H {width-margin}" '
            'fill="none" stroke="#333" stroke-width="2"/>'
            f'<polyline points="{points}" fill="none" stroke="#2563eb" stroke-width="2"/>'
            f'<circle cx="{x(selected["recall"]):.1f}" cy="{y(selected["precision"]):.1f}" '
            'r="6" fill="#dc2626"/>'
            f'<text x="{width//2}" y="{height-10}" text-anchor="middle">Recall (class 1)</text>'
            f'<text x="12" y="{margin-12}">Precision (class 1)</text>'
            f'<text x="{margin}" y="{height-margin+20}">0</text>'
            f'<text x="{width-margin-10}" y="{height-margin+20}">1</text>'
            f'<text x="{margin-20}" y="{margin+5}">1</text>'
            f'<text x="{margin+5}" y="{margin+24}">Threshold: {threshold:.4f}</text>'
            '</svg>')


@op
def evaluate_candidate(context, candidate: dict):
    tune_rows = read_split(candidate["csv"], "tune")
    test_rows = read_split(candidate["csv"], "test")
    estimator = joblib.load(candidate["model"])
    tune_scores = estimator.predict_proba(features(tune_rows))[:, 1]
    threshold, curve = choose_threshold(tune_rows, tune_scores)
    test_scores = estimator.predict_proba(features(test_rows))[:, 1]
    metrics = quality(test_rows, test_scores, threshold)
    for name, result in metrics.items():
        context.log.info(f"test · {name}: precision={result['precision']:.3f}, "
                         f"recall={result['recall']:.3f}, F1={result['f1']:.3f}, "
                         f"support={result['support']}")
    context.log_event(AssetMaterialization(asset_key=["olist", "validation"], metadata={
        "version": candidate["version"], "threshold": threshold,
        "tune_rows": len(tune_rows), "test_rows": len(test_rows),
        "test_metrics": MetadataValue.table([TableRecord({"class": name, **values})
                                             for name, values in metrics.items()]),
        "precision_recall_curve": MetadataValue.json(curve),
    }))
    return {**candidate, "metrics": metrics, "threshold": threshold, "pr_curve": curve}


@op
def register_candidate(context, candidate: dict):
    root = model_root()
    root.mkdir(parents=True, exist_ok=True)
    version_id = candidate["version"]
    destination = root / version_id
    if not destination.exists():
        # Publish weights and manifest together on the registry filesystem.
        with tempfile.TemporaryDirectory(dir=root) as temporary:
            bundle = Path(temporary) / "bundle"
            bundle.mkdir()
            shutil.copyfile(candidate["model"], bundle / "model.joblib")
            manifest = {
                **candidate["identity"], "version": version_id, "status": "candidate",
                "registered_at": datetime.now(timezone.utc).isoformat(),
                "model_sha256": checksum(bundle / "model.joblib"), "metrics": candidate["metrics"],
                "predict_method": "predict_proba", "positive_class": 1,
                "decision_threshold": candidate["threshold"],
                "precision_recall_curve": candidate["pr_curve"],
            }
            (bundle / "pr_curve.svg").write_text(
                curve_svg(candidate["pr_curve"], candidate["threshold"])
            )
            manifest["pr_curve_sha256"] = checksum(bundle / "pr_curve.svg")
            (bundle / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True))
            try:
                bundle.rename(destination)
            except OSError as error:
                if error.errno not in (errno.EEXIST, errno.ENOTEMPTY):
                    raise
    manifest = registered(version_id)
    if (manifest["metrics"] != candidate["metrics"]
            or manifest["decision_threshold"] != candidate["threshold"]
            or manifest["precision_recall_curve"] != candidate["pr_curve"]
            or manifest["pr_curve_sha256"] != checksum(destination / "pr_curve.svg")
            or manifest["model_sha256"] != checksum(Path(candidate["model"]))):
        raise ValueError(f"Conflicting artifact for {version_id}")
    context.log_event(AssetMaterialization(asset_key=["olist", "model_candidate"], metadata={
        "version": version_id, "registry_path": str(destination),
        "precision_recall_plot": MetadataValue.path(str(destination / "pr_curve.svg")),
        "manifest": MetadataValue.json(manifest),
    }))
    context.log.info(f"Кандидат {version_id} доступен в {destination}")
    return candidate["csv"]


@op
def cleanup_training_files(context, filename: str):
    path = Path(filename)
    path.with_name("model.joblib").unlink(missing_ok=True)
    path.unlink(missing_ok=True)
    if path.parent.exists():
        path.parent.rmdir()
    context.log.info("Временные файлы обучения удалены после регистрации кандидата.")
