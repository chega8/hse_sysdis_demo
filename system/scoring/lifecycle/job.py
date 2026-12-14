"""Hourly retraining job; the same function backs the manual teaching run."""

import logging
import os
import time

from .analytics import initialize, train
from .registry import Registry

if __name__ == "__main__":
    registry = Registry(os.environ["DATABASE_URL"], os.environ["MODEL_DIRECTORY"])
    registry.initialize()
    initialize(registry)
    while True:
        try:
            logging.info("Candidate %s", train(registry))
        except ValueError as error:
            logging.info("%s", error)
        except Exception:
            logging.exception("Training job failed")
        time.sleep(3600)
