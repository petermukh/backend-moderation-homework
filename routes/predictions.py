from functools import partial
from typing import Annotated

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
from clients.postgres import DatabaseUnavailable
from schemas import (
    MAX_ID,
    AsyncPredictionRequest,
    ModerationAccepted,
    ModerationResult,
    PredictionRequest,
    validate_id_text,
)
from services.model import (
    ModelBusy,
    PredictionService,
    get_prediction_service,
    run_model,
)
from services.predictions import PredictionServiceFacade, get_predictions
from services.submission import submit

router = APIRouter()
ItemIdQuery = Annotated[int, Query(gt=0, le=MAX_ID), BeforeValidator(validate_id_text)]
Predictions = Annotated[PredictionServiceFacade, Depends(get_predictions)]


@router.post("/predict", response_model=bool)
async def predict(
    advertisement: PredictionRequest,
    background_tasks: BackgroundTasks,
    service: Annotated[PredictionService, Depends(get_prediction_service)],
) -> bool:
    try:
        result = await run_model(service, advertisement)
    except (DatabaseUnavailable, ModelBusy):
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
    except (DatabaseUnavailable, ModelBusy):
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
    task = await submit(request.item_id)
    if task is None:
        raise HTTPException(404, "Advertisement not found")
    return task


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
    except (RedisError, OSError) as exc:
        if isinstance(exc, DatabaseUnavailable):
            raise
        raise HTTPException(
            status_code=503, detail="Prediction cache unavailable"
        ) from exc
    if not closed:
        raise HTTPException(status_code=404, detail="Advertisement not found")
    return Response(status_code=status.HTTP_204_NO_CONTENT)
