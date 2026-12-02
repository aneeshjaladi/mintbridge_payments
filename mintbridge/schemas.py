import uuid
from datetime import datetime
from decimal import Decimal
from typing import Annotated

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from mintbridge.money import SUPPORTED

MAX_AMOUNT_MINOR = 10**12


def _currency(v: str) -> str:
    v = v.upper()
    if v not in SUPPORTED:
        raise ValueError(f"unsupported currency; supported: {', '.join(SUPPORTED)}")
    return v


Currency = Annotated[str, Field(min_length=3, max_length=3), AfterValidator(_currency)]
Amount = Annotated[int, Field(gt=0, le=MAX_AMOUNT_MINOR, strict=True)]


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")  # unknown fields are rejected, not ignored


class AccountCreate(Strict):
    name: str = Field(min_length=1, max_length=100)
    currency: Currency


class FundRequest(Strict):
    amount_minor: Amount


class QuoteCreate(Strict):
    from_currency: Currency
    to_currency: Currency


class PaymentCreate(Strict):
    source_account_id: uuid.UUID
    destination_account_id: uuid.UUID
    quote_id: uuid.UUID
    amount_minor: Amount  # in the SOURCE currency's minor units


class AccountOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    name: str
    currency: str
    balance_minor: int


class QuoteOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    from_currency: str
    to_currency: str
    rate: Decimal
    expires_at: datetime


class PaymentOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: uuid.UUID
    status: str
    source_account_id: uuid.UUID
    destination_account_id: uuid.UUID
    source_currency: str
    target_currency: str
    source_amount_minor: int
    target_amount_minor: int
    fx_rate: Decimal
    failure_reason: str | None = None
    bank_reference: str | None = None
    created_at: datetime
