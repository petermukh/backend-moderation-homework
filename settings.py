import os
from pathlib import Path


KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
MODERATION_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"
MODERATION_GROUP = "moderation-worker"
LOGS_DIR = Path(__file__).resolve().parent / "logs"
