import os
from pathlib import Path

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
MODERATION_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"
MODERATION_GROUP = "moderation-worker"
LOGS_DIR = Path(__file__).resolve().parent / "logs"

MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
if not (
    0 <= MODEL_DELAY_MIN_S <= MODEL_DELAY_MAX_S
    and 0 <= MODEL_FAILURE_RATE <= 1
    and MODEL_TIMEOUT_S > 0
):
    raise ValueError("Invalid model delay, failure rate or timeout")
