import hashlib
import os
import tempfile
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from .model import Artifact, BASELINE, Routing
from score_engine.models import Features


class Registry:
    def __init__(self, url, directory):
        self.url, self.root = url, Path(directory)
        self.routing = Routing()
        self.signature = None

    def connection(self):
        return psycopg.connect(self.url, connect_timeout=3)

    def store(self, artifact):
        data = artifact.model_dump_json().encode()
        name = hashlib.sha256(data).hexdigest()
        with tempfile.NamedTemporaryFile(dir=self.root, delete=False) as tmp:
            tmp.write(data)
        os.replace(tmp.name, self.root / name)
        return name

    def load(self, name):
        if len(name) != 64 or any(c not in "0123456789abcdef" for c in name):
            raise ValueError("Некорректная ссылка на артефакт")
        data = (self.root / name).read_bytes()
        if hashlib.sha256(data).hexdigest() != name:
            raise ValueError("Контрольная сумма артефакта не совпала")
        artifact = Artifact.model_validate_json(data)
        artifact.score(Features(paid_orders=0, unpaid_orders=0))
        return artifact

    def initialize(self):
        self.root.mkdir(parents=True, exist_ok=True)
        with self.connection() as db:
            db.execute("SELECT pg_advisory_xact_lock(841015)")
            db.execute("""CREATE TABLE IF NOT EXISTS ml_release (
                singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
                active text NOT NULL REFERENCES models(version), trial text REFERENCES models(version),
                previous text REFERENCES models(version), mode text CHECK(mode IN ('shadow','canary')))""")
            db.execute(
                "INSERT INTO models(version,artifact_uri,status) VALUES ('baseline-v1',%s,'active') ON CONFLICT DO NOTHING",
                (self.store(BASELINE),),
            )
            db.execute(
                "INSERT INTO ml_release(active) VALUES ('baseline-v1') ON CONFLICT DO NOTHING"
            )
        self.refresh()

    def register(self, version, artifact, metrics):
        uri = self.store(artifact)
        with self.connection() as db:
            db.execute(
                "INSERT INTO models(version,artifact_uri,status,metrics) VALUES (%s,%s,'candidate',%s)",
                (version, uri, Jsonb(metrics)),
            )

    def refresh(self):
        with self.connection() as db:
            row = db.execute("""SELECT a.version,a.artifact_uri,t.version,t.artifact_uri,r.mode
                FROM ml_release r JOIN models a ON a.version=r.active LEFT JOIN models t ON t.version=r.trial""").fetchone()
        if row and row != self.signature:
            active, uri, trial, trial_uri, mode = row
            routing = Routing(
                (active, self.load(uri)),
                (trial, self.load(trial_uri)) if trial else None,
                mode,
            )
            self.routing, self.signature = routing, row

    def release(self, action, version=None):
        with self.connection() as db:
            active, trial, previous = db.execute(
                "SELECT active,trial,previous FROM ml_release FOR UPDATE"
            ).fetchone()
            if action != "rollback" and not version:
                raise ValueError("Укажите версию")
            if action == "rollback":
                if not trial and not previous:
                    return
                new_active, new_trial, mode = (
                    (active if trial else previous),
                    None,
                    None,
                )
            else:
                if version == active:
                    raise ValueError("Версия уже активна")
                new_active = version if action == "activate" else active
                new_trial = None if action == "activate" else version
                mode = None if action == "activate" else action
            for target in {new_active, new_trial} - {None}:
                row = db.execute(
                    "SELECT artifact_uri,metrics FROM models WHERE version=%s",
                    (target,),
                ).fetchone()
                if not row:
                    raise ValueError("Версия отсутствует")
                self.load(row[0])
                if action == "activate" and (
                    not row[1].get("passed")
                    or row[1].get("reference_version") != active
                ):
                    raise ValueError(
                        "Для активации нужна успешная проверка качества на отложенной выборке"
                    )
            db.execute(
                "UPDATE models SET status='candidate' WHERE status IN ('shadow','canary')"
            )
            if active != new_active:
                db.execute(
                    "UPDATE models SET status='retired' WHERE version=%s", (active,)
                )
                previous = active if action != "rollback" else None
            db.execute(
                "UPDATE models SET status='active' WHERE version=%s", (new_active,)
            )
            if new_trial:
                db.execute(
                    "UPDATE models SET status=%s WHERE version=%s", (mode, new_trial)
                )
            db.execute(
                "UPDATE ml_release SET active=%s,trial=%s,mode=%s,previous=%s",
                (new_active, new_trial, mode, previous),
            )
