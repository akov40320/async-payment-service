import json
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, field_validator

from payment_service.config import MAX_ATTEMPTS
from payment_service.models import Currency, Status


class PaymentCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    amount: Annotated[Decimal, Field(gt=0, max_digits=18, decimal_places=2)]
    currency: Currency
    description: str = Field(max_length=500)
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: HttpUrl

    @field_validator("description")
    @classmethod
    def valid_description(cls, value: str) -> str:
        if "\x00" in value:
            raise ValueError("description must not contain NUL")
        try:
            value.encode("utf-8")
        except UnicodeError as exc:
            raise ValueError("description must contain valid Unicode") from exc
        return value

    @field_validator("webhook_url")
    @classmethod
    def url_length(cls, value: HttpUrl) -> HttpUrl:
        if value.username is not None or value.password is not None:
            raise ValueError("webhook_url must not contain credentials")
        if value.fragment is not None:
            raise ValueError("webhook_url must not contain a fragment")
        if len(str(value)) > 2048:
            raise ValueError("webhook_url is too long")
        return value

    @field_validator("metadata")
    @classmethod
    def valid_metadata(cls, value: dict[str, Any]) -> dict[str, Any]:
        try:
            # PostgreSQL JSONB rejects NUL and invalid Unicode even in nested strings.
            stack = [(value, 0)]
            while stack:
                item, depth = stack.pop()
                if depth > 32:
                    raise ValueError("metadata nesting limit exceeded")
                if isinstance(item, dict):
                    stack.extend((entry, depth + 1) for pair in item.items() for entry in pair)
                elif isinstance(item, list):
                    stack.extend((entry, depth + 1) for entry in item)
                elif isinstance(item, str) and "\x00" in item:
                    raise ValueError("NUL is not supported")
            encoded = json.dumps(value, allow_nan=False, ensure_ascii=False).encode("utf-8")
            if len(encoded) > 65536:
                raise ValueError("metadata exceeds 64 KiB")
        except (ValueError, TypeError, RecursionError) as exc:
            raise ValueError("metadata must contain valid JSON (max 64 KiB, depth 32)") from exc
        return value


class PaymentAccepted(BaseModel):
    payment_id: UUID
    status: Status
    created_at: datetime


class PaymentRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any] = Field(validation_alias="metadata_json")
    status: Status
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None


class PaymentEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    payment_id: UUID
    attempt: int = Field(default=1, ge=1, le=MAX_ATTEMPTS, strict=True)
