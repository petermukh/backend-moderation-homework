from functools import partial
from typing import Annotated
from uuid import uuid4

from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    HTTPException,
    Path,
    Query,
    status,
)
from pydantic import BeforeValidator

from audit import write_prediction
from database import get_pg_connection
from moderation_repository import ModerationTaskRepository, OutboxRepository
from repositories import ItemRepository
from schemas import (
    MAX_ID,
    AsyncPredictionRequest,
    ModerationAccepted,
    ModerationEvent,
    ModerationResult,
    PredictionRequest,
    validate_id_text,
)
from services import PredictionService, get_prediction_service


router = APIRouter()


@router.post("/predict", response_model=bool)
def predict(
    advertisement: PredictionRequest,
    background_tasks: BackgroundTasks,
    service: Annotated[PredictionService, Depends(get_prediction_service)],
) -> bool:
    try:
        result = service.predict(advertisement)
    except Exception as exc:
        raise HTTPException(status_code=500, detail="Prediction failed") from exc
    background_tasks.add_task(
        write_prediction, advertisement.item_id, result, "/predict"
    )
    return result


@router.post("/simple_predict", response_model=bool)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=MAX_ID), BeforeValidator(validate_id_text)],
    background_tasks: BackgroundTasks,
    service: Annotated[PredictionService, Depends(get_prediction_service)],
) -> bool:
    try:
        async with get_pg_connection() as connection:
            advertisement = await ItemRepository(connection).get_for_prediction(item_id)
        if advertisement is not None:
            result = service.predict(advertisement)
            background_tasks.add_task(
                write_prediction, item_id, result, "/simple_predict"
            )
            return result
    except Exception as exc:
        raise HTTPException(status_code=500, detail="Prediction failed") from exc

    raise HTTPException(status_code=404, detail="Advertisement not found")


@router.post("/async_predict", status_code=status.HTTP_202_ACCEPTED)
async def async_predict(request: AsyncPredictionRequest) -> ModerationAccepted:
    async with get_pg_connection() as connection, connection.transaction():
        task = await ModerationTaskRepository(connection).create_pending(
            request.item_id
        )
        if task is None:
            raise HTTPException(status_code=404, detail="Advertisement not found")
        await OutboxRepository(connection).enqueue(
            ModerationEvent(
                event_id=uuid4(),
                task_id=task["id"],
                item_id=request.item_id,
                created_at=task["created_at"],
            )
        )
    return ModerationAccepted(task_id=task["id"])


@router.get("/moderation_result/{task_id}")
async def moderation_result(
    task_id: Annotated[
        int,
        Path(gt=0, le=MAX_ID),
        BeforeValidator(partial(validate_id_text, name="task_id")),
    ],
) -> ModerationResult:
    async with get_pg_connection() as connection:
        result = await ModerationTaskRepository(connection).get_result(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Moderation task not found")
    return result
