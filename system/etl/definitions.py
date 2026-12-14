import csv
import gzip
import json
import os
from itertools import islice
from pathlib import Path

import duckdb
from redis import Redis
from dagster import (AssetMaterialization, DefaultScheduleStatus, Definitions, MetadataValue,
                     In, Nothing, ScheduleDefinition, TableRecord, job, op)

from deploy import deploy
from training import cleanup_training_files, evaluate_candidate, register_candidate, train_candidate
from source import CHECKSUMS, REVISION, checksum, source_files


@op
def verify_archives(context):
    context.log.info(f"Проверяем архивы Olist, ревизия {REVISION}")
    files = source_files()
    archives = []
    for table, filename in files.items():
        with gzip.open(filename, "rt", encoding="utf-8", newline="") as stream:
            fields = next(csv.reader(stream))
        size = Path(filename).stat().st_size
        context.log.info(f"{table} — SHA-256 проверена, архив {size:,} байт. "
                         f"Колонки ({len(fields)}): {', '.join(fields)}")
        archives.append(TableRecord({"archive": Path(filename).name, "bytes": size,
                                    "fields": ", ".join(fields)}))
    context.log_event(AssetMaterialization(
        asset_key=["olist", "source_archives"],
        metadata={"revision": REVISION, "archives": MetadataValue.table(archives)},
    ))
    return files


def read_source(db, table, filename):
    # Table names come only from the pinned source manifest.
    if table not in CHECKSUMS:
        raise ValueError(f"Unknown Olist source: {table}")
    db.read_csv(filename, all_varchar=True, header=True).create(table)
    key = "order_id, order_item_id" if table == "order_items" else {
        "orders": "order_id", "customers": "customer_id", "sellers": "seller_id"
    }[table]
    db.execute(f"ALTER TABLE {table} ADD PRIMARY KEY ({key})")
    return db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


@op
def publish_delivery_dataset(context, files: dict):
    run_dir = Path(os.environ["DAGSTER_HOME"]) / "work" / context.run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    dataset = run_dir / "dataset.csv"
    with duckdb.connect(":memory:") as db:
        for table, filename in files.items():
            rows = read_source(db, table, filename)
            context.log.info(f"{table} — прочитано {rows:,} строк, первичный ключ проверен")
        db.execute(Path(__file__).with_name("dataset.sql").read_text())
        groups = db.execute("""
            SELECT split, late, count(*), max(population)
            FROM sampled GROUP BY split, late ORDER BY split, late
        """).fetchall()
        quotas = {"train": 8000, "tune": 1000, "test": 1000}
        if {s: sum(n for part, _, n, _ in groups if part == s) for s in quotas} != quotas:
            raise ValueError(f"Unexpected class counts: {groups}")
        if any(not any(part == s and label == 1 for part, label, _, _ in groups) for s in quotas):
            raise ValueError(f"No late orders in a data split: {groups}")
        training = db.sql("SELECT * EXCLUDE (seller_late_count) FROM sampled ORDER BY order_id")
        fields = training.columns
        training.write_csv(str(dataset), header=True)
        snapshots = {}
        for seller, day, delivered, late in db.execute("""
            SELECT DISTINCT seller_id, history_date, seller_delivered_count, seller_late_count
            FROM sampled
        """).fetchall():
            key = f"delivery:v1:seller:{seller}:{day}"
            snapshots[key] = json.dumps({"delivered_count": delivered, "late_count": late})

    total = sum(n for _, _, n, _ in groups)
    digest = checksum(dataset)
    context.log.info(f"dataset.csv — {total:,} строк × {len(fields)} колонок. "
                     f"Поля: {', '.join(fields)}. SHA-256: {digest}")
    for split, label, rows, population in groups:
        meaning = "опоздали" if label else "в срок"
        context.log.info(f"{split} · late={label} ({meaning}) — до отбора {population:,}, "
                         f"в CSV {rows:,}")
    with Redis.from_url(os.environ["OLIST_REDIS_URL"]) as client:
        client.mset(snapshots)
    context.log.info(f"Redis — опубликовано {len(snapshots):,} срезов продавцов без TTL")
    context.add_output_metadata({"source_revision": REVISION, "rows": total, "sha256": digest,
                                 "fields": fields, "class_counts": str(groups),
                                 "seller_snapshots": len(snapshots)})
    with dataset.open(newline="") as stream:
        preview = [TableRecord(row) for row in islice(csv.DictReader(stream), 5)]
    context.log_event(AssetMaterialization(
        asset_key=["olist", "delivery_dataset"],
        description="Снимок временного CSV до удаления: первые пять строк по order_id.",
        metadata={"rows": total, "columns": len(fields), "bytes": dataset.stat().st_size,
                  "sha256": digest, "preview": MetadataValue.table(preview),
                  "classes": MetadataValue.table([
                      TableRecord({"split": split, "late": label, "before_sampling": population,
                                   "sampled": n}) for split, label, n, population in groups
                  ])},
    ))
    example = min(snapshots)
    context.log_event(AssetMaterialization(
        asset_key=["olist", "seller_history"],
        metadata={"keys": len(snapshots), "database": 1, "example_key": example,
                  "example_value": MetadataValue.json(json.loads(snapshots[example]))},
    ))
    return str(dataset)


@op
def review_dataset(context, filename: str):
    """Check the CSV supplied to downstream steps against the online feature store."""
    path = Path(filename)
    with path.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    keys = [f"delivery:v1:seller:{r['seller_id']}:{r['history_date']}" for r in rows]
    with Redis.from_url(os.environ["OLIST_REDIS_URL"]) as client:
        values = client.mget(keys)
    for row, value in zip(rows, values):
        if value is None:
            raise ValueError(f"Missing Redis snapshot for order {row['order_id']}")
        history = json.loads(value)
        count = history["delivered_count"]
        rate = history["late_count"] / count if count else 0
        if count != int(row["seller_delivered_count"]) or rate != float(row["seller_late_rate"]):
            raise ValueError(f"CSV/Redis mismatch for order {row['order_id']}")
    context.log.info(f"CSV и Redis сверены для {len(rows):,} заказов. Пример: {rows[0]}")
    context.log_event(AssetMaterialization(
        asset_key=["olist", "dataset_review"],
        metadata={"orders_checked": len(rows), "mismatches": 0},
    ))

    return filename


@op(ins={"after_cleanup": In(Nothing)})
def deploy_model(context):
    version_id = deploy(server=os.environ["MLSERVER_URL"])
    context.log.info(f"MLServer готов принимать запросы для olist {version_id}")
    context.log_event(AssetMaterialization(asset_key=["olist", "deployed_model"],
                                          metadata={"model": "olist", "version": version_id}))


@job
def delivery_dataset():
    dataset = review_dataset(publish_delivery_dataset(verify_archives()))
    candidate = train_candidate(dataset)
    deploy_model(cleanup_training_files(register_candidate(evaluate_candidate(candidate))))


defs = Definitions(jobs=[delivery_dataset], schedules=[
    ScheduleDefinition(job=delivery_dataset, cron_schedule="0 * * * *", execution_timezone="UTC",
                       default_status=DefaultScheduleStatus.RUNNING)
])
