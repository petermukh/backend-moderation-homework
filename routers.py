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
    Response,
    status,
)
from pydantic import BeforeValidator
from redis.exceptions import RedisError

from audit import write_prediction
from database import DatabaseUnavailable, get_pg_connection
from moderation_repository import ModerationTaskRepository, OutboxRepository
from prediction_repository import PredictionRepository, get_prediction_repository
from schemas import (
    MAX_ID,
    AsyncPredictionRequest,
    ModerationAccepted,
    ModerationEvent,
    ModerationResult,
    PredictionRequest,
    validate_id_text,
)
from services import PredictionService, get_prediction_service, run_model

router = APIRouter()
ItemIdQuery = Annotated[int, Query(gt=0, le=MAX_ID), BeforeValidator(validate_id_text)]
Predictions = Annotated[PredictionRepository, Depends(get_prediction_repository)]


@router.post("/predict", response_model=bool)
async def predict(
    advertisement: PredictionRequest,
    background_tasks: BackgroundTasks,
    service: Annotated[PredictionService, Depends(get_prediction_service)],
) -> bool:
    try:
        result = await run_model(service, advertisement)
    except DatabaseUnavailable:
        raise
    except TimeoutError as exc:
        raise HTTPException(503, "Model timeout. Try /async_predict") from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail="Prediction failed") from exc
    background_tasks.add_task(
        write_prediction, advertisement.item_id, result, "/predict"
    )
    return result


@router.post("/simple_predict", response_model=bool)
async def simple_predict(
    item_id: ItemIdQuery,
    background_tasks: BackgroundTasks,
    service: Annotated[PredictionService, Depends(get_prediction_service)],
    predictions: Predictions,
) -> bool:
    try:
        result = await predictions.get_item_result(item_id, service)
    except DatabaseUnavailable:
        raise
    except TimeoutError as exc:
        raise HTTPException(503, "Model timeout. Try /async_predict") from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail="Prediction failed") from exc

    if result is None:
        raise HTTPException(status_code=404, detail="Advertisement not found")
    background_tasks.add_task(write_prediction, item_id, result, "/simple_predict")
    return result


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
    predictions: Predictions,
) -> ModerationResult:
    result = await predictions.get_task_result(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Moderation task not found")
    return result


@router.post("/close", status_code=status.HTTP_204_NO_CONTENT)
async def close(item_id: ItemIdQuery, predictions: Predictions) -> Response:
    try:
        closed = await predictions.close_item(item_id)
    except RedisError as exc:
        raise HTTPException(
            status_code=503, detail="Prediction cache unavailable"
        ) from exc
    if not closed:
        raise HTTPException(status_code=404, detail="Advertisement not found")
    return Response(status_code=status.HTTP_204_NO_CONTENT)
