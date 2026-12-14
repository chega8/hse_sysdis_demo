"""Load a registered Olist candidate into MLServer by version."""
import argparse
import fcntl
import hashlib
import json
import re
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from urllib.request import Request, urlopen


REGISTRY = Path("/model_registry/olist")


def latest_version(root):
    candidates = []
    for path in root.glob("delivery-*/manifest.json"):
        version_id = path.parent.name
        if not re.fullmatch(r"delivery-[0-9a-f]{20}", version_id):
            continue
        timestamp = json.loads(path.read_text()).get("registered_at")
        # Candidates registered before timestamps were introduced sort first.
        registered_at = datetime.fromisoformat(timestamp) if timestamp else datetime.min.replace(tzinfo=timezone.utc)
        candidates.append((registered_at, version_id))
    if not candidates:
        raise ValueError(f"No registered Olist models in {root}")
    return max(candidates)[1]


def deploy(version_id=None, server="http://localhost:8080"):
    target = Path("/serving/olist/model-settings.json")
    target.parent.mkdir(exist_ok=True)
    with Path("/serving/.deploy.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if version_id is None:
            version_id = latest_version(REGISTRY)
        if not re.fullmatch(r"delivery-[0-9a-f]{20}", version_id):
            raise ValueError("Expected delivery-<20 hex digits>")
        directory = REGISTRY / version_id
        manifest = json.loads((directory / "manifest.json").read_text())
        artifact = directory / "model.joblib"
        if manifest["version"] != version_id or hashlib.sha256(artifact.read_bytes()).hexdigest() != manifest["model_sha256"]:
            raise ValueError("Registry checksum or version mismatch")
        for package, expected in manifest["packages"].items():
            if version(package) != expected:
                raise ValueError(f"{package} requires {expected}, installed {version(package)}")

        settings = {"name": "olist", "implementation": "mlserver_sklearn.SKLearnModel",
                    "parameters": {"uri": str(artifact), "version": version_id}}
        previous = target.read_bytes() if target.exists() else None
        temp = target.with_suffix(".tmp")
        temp.write_text(json.dumps(settings))
        temp.replace(target)
        try:
            request = Request(f"{server}/v2/repository/models/olist/load", method="POST")
            with urlopen(request, timeout=60):
                pass
            with urlopen(f"{server}/v2/models/olist/versions/{version_id}/ready", timeout=10):
                pass
        except Exception:
            if previous is None:
                target.unlink()
            else:
                temp.write_bytes(previous)
                temp.replace(target)
            raise
    return version_id


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version", nargs="?", help="Version to deploy (default: latest registered)")
    print(f"Loaded olist {deploy(parser.parse_args().version)}")
