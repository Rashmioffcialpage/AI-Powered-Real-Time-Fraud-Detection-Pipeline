"""Standalone training entrypoint. Runs as a one-off job (locally or as a
Kubernetes CronJob) to retrain the fraud classifier and persist the
artifact to MODEL_PATH."""

import logging
import os

from .config import settings
from .model import train_model

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("train")


def main() -> None:
    model = train_model(settings.database_url)
    os.makedirs(os.path.dirname(settings.model_path) or ".", exist_ok=True)
    model.save(settings.model_path)
    logger.info(
        "model saved to %s (version=%s, auc=%s, n=%d, fraud=%d)",
        settings.model_path,
        model.version,
        model.auc,
        model.num_transactions,
        model.num_fraud,
    )


if __name__ == "__main__":
    main()
