import hashlib
import math
from collections import defaultdict

from psycopg.types.json import Jsonb

from .model import Artifact
from score_engine.models import Features


def initialize(registry):
    with registry.connection() as db:
        db.execute("SELECT pg_advisory_xact_lock(841018)")
        db.execute("""CREATE TABLE IF NOT EXISTS ml_outcomes (
            order_id uuid PRIMARY KEY REFERENCES orders(id), unpaid boolean NOT NULL, available_at timestamptz NOT NULL)""")
        db.execute("""CREATE TABLE IF NOT EXISTS ml_shadow (
            prediction_id bigint PRIMARY KEY REFERENCES prediction_log(id), version text NOT NULL, score float8 NOT NULL)""")


def train(registry):
    with registry.connection() as db:
        db.execute("SELECT pg_advisory_xact_lock(841017)")
        rows = db.execute("""SELECT p.id,p.features,o.unpaid FROM prediction_log p
            JOIN ml_outcomes o USING(order_id) WHERE o.available_at<=now() AND p.feature_version='history-v1'
            ORDER BY p.ts,p.id""").fetchall()
        if len(rows) < 40:
            raise ValueError("Нужно хотя бы 40 прогнозов с доступным исходом")
        active_version, active_uri = db.execute(
            "SELECT version,artifact_uri FROM models JOIN ml_release ON version=active"
        ).fetchone()
        digest = hashlib.sha256(active_version.encode())
        for identifier, _, label in rows:
            digest.update(f"{identifier}:{int(label)};".encode())
        version = "logreg-" + digest.hexdigest()[:12]
        if db.execute("SELECT 1 FROM models WHERE version=%s", (version,)).fetchone():
            return version
        samples = [(Features.model_validate(f), int(y)) for _, f, y in rows]
        split = len(samples) * 4 // 5
        training, validation = samples[:split], samples[split:]
        inputs = [
            (1, math.log1p(f.paid_orders), math.log1p(f.unpaid_orders), y)
            for f, y in training
        ]
        weights = [0.0, 0.0, 0.0]
        for _ in range(160):
            gradient = [0.0, 0.0, 0.0]
            for a, b, c, y in inputs:
                z = sum(w * x for w, x in zip(weights, (a, b, c)))
                error = 1 / (1 + math.exp(-max(-40, min(40, z)))) - y
                for i, x in enumerate((a, b, c)):
                    gradient[i] += error * x
            weights = [w - 0.15 * g / len(training) for w, g in zip(weights, gradient)]
        candidate = Artifact(kind="logistic", weights=tuple(weights))
        active = registry.load(active_uri)

        def brier(model):
            return sum((model.score(f) - y) ** 2 for f, y in validation) / len(
                validation
            )

        loss, reference = brier(candidate), brier(active)
        metrics = dict(
            train=len(training),
            holdout=len(validation),
            brier=loss,
            reference_brier=reference,
            reference_version=active_version,
            passed=loss <= reference and loss <= 0.25,
        )
        db.execute(
            "INSERT INTO models(version,artifact_uri,status,metrics) VALUES (%s,%s,'candidate',%s)",
            (version, registry.store(candidate), Jsonb(metrics)),
        )
        return version


def histogram(values, edges):
    counts = [0] * (len(edges) + 1)
    for value in values:
        counts[sum(value >= edge for edge in edges)] += 1
    return counts


def monitor(registry):
    with registry.connection() as db:
        rows = db.execute("""SELECT p.ts::date=current_date,p.features,p.score,p.model_version,p.fallback_used,
            CASE WHEN o.available_at<=now() THEN o.unpaid END,s.version,s.score
            FROM prediction_log p LEFT JOIN ml_outcomes o USING(order_id)
            LEFT JOIN ml_shadow s ON s.prediction_id=p.id
            WHERE p.ts::date IN (current_date,current_date-7)""").fetchall()
    windows = defaultdict(lambda: [[], []])
    versions = defaultdict(lambda: dict(n=0, known=0, loss=0.0, fallback=0))
    for today, f, score, version, fallback, label, shadow, shadow_score in rows:
        for key, value in (
            ("paid_orders", f["paid_orders"]),
            ("unpaid_orders", f["unpaid_orders"]),
            ("score", score),
        ):
            windows[key][int(today)].append(value)
        if today:
            for key, value in [(version, score)] + (
                [("shadow · " + shadow, shadow_score)] if shadow else []
            ):
                group = versions[key]
                group["n"] += 1
                group["fallback"] += int(fallback)
                if label is not None:
                    group["known"] += 1
                    group["loss"] += (value - int(label)) ** 2
    drift = {}
    for key, pair in windows.items():
        edges = [0.1, 0.25, 0.5, 0.75, 0.9] if key == "score" else [2, 5, 10, 20, 40]
        old, new = [histogram(values, edges) for values in pair]
        psi = None
        if all(pair):
            a, b = [
                [(v + 0.5) / (sum(counts) + len(counts) * 0.5) for v in counts]
                for counts in (old, new)
            ]
            psi = sum((q - p) * math.log(q / p) for p, q in zip(a, b))
        drift[key] = dict(
            psi=psi,
            alert=psi is not None and psi >= 0.25,
            reference=old,
            current=new,
            edges=edges,
        )
    for group in versions.values():
        loss = group.pop("loss")
        group["brier"] = loss / group["known"] if group["known"] else None
        group["fallback_rate"] = group.pop("fallback") / group["n"]
    return dict(drift=drift, versions=dict(versions))
