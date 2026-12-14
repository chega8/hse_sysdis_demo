"""Pinned gzip copies of the Olist CSVs (CC BY-NC-SA 4.0)."""

import hashlib
import os
import shutil
import tempfile
from pathlib import Path
from urllib.request import urlopen

REVISION = "6e7f3d9b614655007f94dda9063ac3d5fb14fed9"
CHECKSUMS = {
    "orders": "568f79f75ada2731fe7b0757d681da42dd7fdb96d450261e472f75fed5a86183",
    "order_items": "9f6a286ffe90cd96f44d635672eb1d9b5dcc67cd3ca57579737be55483099d41",
    "customers": "2aa155eb4bf6f514ffb6c164575470fc19d33aa04a4bf34f8510f820a30c4813",
    "sellers": "f6f5e86c64f38de5e15b107007cfba3dc46d2adfed1146fb94d26f0197bd56f9",
}


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def source_files():
    directory = Path(os.getenv("OLIST_DATA_DIR", "/data/olist"))
    directory.mkdir(parents=True, exist_ok=True)
    files = {}
    for table, expected in CHECKSUMS.items():
        name = f"olist_{table}_dataset.csv.gz"
        path = directory / name
        if not path.exists():
            url = f"https://raw.githubusercontent.com/infobarbosa/dataset-olist/{REVISION}/data/{name}"
            with tempfile.NamedTemporaryFile(dir=directory, delete=False) as tmp:
                temporary = Path(tmp.name)
            try:
                with urlopen(url, timeout=90) as response, temporary.open("wb") as target:
                    shutil.copyfileobj(response, target)
                if checksum(temporary) != expected:
                    raise ValueError(f"Unexpected download checksum: {name}")
                temporary.replace(path)
            finally:
                temporary.unlink(missing_ok=True)
        if checksum(path) != expected:
            raise ValueError(f"Unexpected archive checksum: {path}")
        files[table] = str(path)
    return files
