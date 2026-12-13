import json
import logging
from datetime import datetime, timezone

from settings import LOGS_DIR


logger = logging.getLogger(__name__)


def write_prediction(item_id: int, is_violation: bool, endpoint: str) -> None:
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "item_id": item_id,
        "is_violation": is_violation,
        "endpoint": endpoint,
    }
    try:
        LOGS_DIR.mkdir(parents=True, exist_ok=True)
        with (LOGS_DIR / "predictions.jsonl").open("a", encoding="utf-8") as file:
            file.write(json.dumps(record) + "\n")
    except OSError:
        logger.exception("Could not append prediction audit for item %s", item_id)
