from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BeforeValidator

from database import get_pg_connection
from repositories import ItemRepository
from schemas import PredictionRequest, validate_item_id_text
from services import PredictionService, get_prediction_service


router = APIRouter()


@router.post("/predict", response_model=bool)
def predict(
    advertisement: PredictionRequest,
    service: Annotated[PredictionService, Depends(get_prediction_service)],
) -> bool:
    try:
        return service.predict(advertisement)
    except Exception as exc:
        raise HTTPException(status_code=500, detail="Prediction failed") from exc


@router.post("/simple_predict", response_model=bool)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=2_147_483_647), BeforeValidator(validate_item_id_text)],
    service: Annotated[PredictionService, Depends(get_prediction_service)],
) -> bool:
    try:
        async with get_pg_connection() as connection:
            advertisement = await ItemRepository(connection).get_for_prediction(item_id)
        if advertisement is not None:
            return service.predict(advertisement)
    except Exception as exc:
        raise HTTPException(status_code=500, detail="Prediction failed") from exc

    raise HTTPException(status_code=404, detail="Advertisement not found")
