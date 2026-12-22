import asyncio
from asyncio import sleep
from random import random, uniform

import metrics
import settings
from repositories.catalog import ModerationRepository
from schemas import PredictionRequest


class PredictionService:
    def __init__(self, repository: ModerationRepository) -> None:
        self.repository = repository

    def predict(self, advertisement: PredictionRequest) -> bool:
        """Return True when the advertisement has a violation."""
        if advertisement.is_verified_seller:
            return False
        return (
            advertisement.images_qty
            < self.repository.minimum_images_for_unverified_seller()
        )


def get_prediction_service() -> PredictionService:
    return PredictionService(ModerationRepository())


class ModelError(Exception):
    pass


class ModelBusy(ModelError):
    pass


# API and worker each run a single event loop in their own process.
slots = asyncio.Semaphore(settings.MODEL_MAX_CONCURRENCY)


async def run_model(
    service: PredictionService, advertisement: PredictionRequest
) -> bool:
    try:
        async with asyncio.timeout(settings.MODEL_QUEUE_TIMEOUT_S):
            await slots.acquire()
    except TimeoutError as exc:
        metrics.model_rejected.inc()
        raise ModelBusy("Model capacity exhausted") from exc
    try:
        with metrics.model_in_flight.track_inprogress():
            return await _infer(service, advertisement)
    finally:
        slots.release()


async def _infer(service: PredictionService, advertisement: PredictionRequest) -> bool:
    with metrics.model_time.time():
        try:
            async with asyncio.timeout(settings.MODEL_TIMEOUT_S):
                await sleep(
                    uniform(settings.MODEL_DELAY_MIN_S, settings.MODEL_DELAY_MAX_S)
                )
                if random() < settings.MODEL_FAILURE_RATE:
                    raise ModelError("Injected model failure")
                result = service.predict(advertisement)
        except TimeoutError:
            metrics.predictions.labels("timeout").inc()
            raise
        except Exception:
            metrics.predictions.labels("error").inc()
            raise
        metrics.predictions.labels("violation" if result else "ok").inc()
        return result
