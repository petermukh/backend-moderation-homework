from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
)


MAX_ID = 2_147_483_647
PositiveId = Annotated[StrictInt, Field(gt=0, le=MAX_ID)]


def validate_id_text(value: str, *, name: str = "item_id") -> str:
    if not (value.isascii() and value.isdecimal()):
        raise ValueError(f"{name} must be a positive integer")
    return value


class PredictionRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    seller_id: StrictInt = Field(gt=0)
    is_verified_seller: StrictBool
    item_id: StrictInt = Field(gt=0)
    name: StrictStr = Field(min_length=1)
    description: StrictStr = Field(min_length=1)
    category: StrictInt = Field(gt=0)
    images_qty: StrictInt = Field(ge=0)


class AsyncPredictionRequest(BaseModel):
    item_id: PositiveId


class ModerationAccepted(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class ModerationResult(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None


class ModerationEvent(BaseModel):
    event_id: UUID
    task_id: PositiveId
    item_id: PositiveId
    created_at: AwareDatetime
