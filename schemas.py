from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, StrictStr


def validate_item_id_text(value: str) -> str:
    if not (value.isascii() and value.isdecimal()):
        raise ValueError("item_id must be a positive integer")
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
