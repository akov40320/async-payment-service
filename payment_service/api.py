import hmac
import logging
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DBAPIError, SQLAlchemyError, TimeoutError as PoolTimeout
from starlette.types import ASGIApp, Receive, Scope, Send

from payment_service.config import Settings
from payment_service.db import Database
from payment_service.repositories.payments import IdempotencyConflict, PaymentNotFound, PaymentRepository
from payment_service.schemas import PaymentAccepted, PaymentCreate, PaymentRead
from payment_service.services import PaymentService

logger = logging.getLogger(__name__)


class RequestSizeLimit:
    """Bound the request body, including chunked requests with no Content-Length."""

    def __init__(self, app: ASGIApp, max_bytes: int = 256 * 1024):
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["method"] != "POST":
            await self.app(scope, receive, send)
            return
        data = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            chunk = message.get("body", b"")
            if len(data) + len(chunk) > self.max_bytes:
                await JSONResponse({"detail": "Request body too large"}, status_code=413)(scope, receive, send)
                return
            data.extend(chunk)
            if not message.get("more_body", False):
                break
        pending = True

        async def replay():
            nonlocal pending
            if pending:
                pending = False
                return {"type": "http.request", "body": bytes(data), "more_body": False}
            return await receive()

        await self.app(scope, replay, send)


async def require_api_key(request: Request, x_api_key: Annotated[str | None, Header()] = None) -> None:
    expected = request.app.state.settings.api_key.get_secret_value().encode()
    if x_api_key is None or not hmac.compare_digest(x_api_key.encode(), expected):
        raise HTTPException(401, "Invalid API key")


def get_payment_service(request: Request) -> PaymentService:
    return request.app.state.payments


router = APIRouter(prefix="/api/v1/payments", dependencies=[Depends(require_api_key)])


@router.post("", response_model=PaymentAccepted, status_code=202)
async def create_payment(
    body: PaymentCreate,
    service: Annotated[PaymentService, Depends(get_payment_service)],
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)],
) -> PaymentAccepted:
    if not idempotency_key.strip() or any(ord(char) < 32 or ord(char) == 127 for char in idempotency_key):
        raise HTTPException(422, "Invalid Idempotency-Key")
    try:
        payment = await service.create(body, idempotency_key)
    except IdempotencyConflict:
        raise HTTPException(409, "Idempotency-Key already used with different data") from None
    return PaymentAccepted(payment_id=payment.id, status=payment.status, created_at=payment.created_at)


@router.get("/{payment_id}", response_model=PaymentRead)
async def get_payment(payment_id: UUID, service: Annotated[PaymentService, Depends(get_payment_service)]):
    try:
        return await service.get(payment_id)
    except PaymentNotFound:
        raise HTTPException(404, "Payment not found") from None


def create_app(settings: Settings | None = None, payments: PaymentService | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.settings = settings or Settings()
        db = None if payments is not None else Database(app.state.settings)
        app.state.db = db
        app.state.payments = payments if payments is not None else PaymentService(PaymentRepository(db.sessions))
        try:
            yield
        finally:
            if db is not None:
                await db.close()

    app = FastAPI(title="Payment Processing Service", lifespan=lifespan,
                  docs_url=None, redoc_url=None, openapi_url=None)
    app.add_middleware(RequestSizeLimit)
    app.include_router(router)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_request: Request, error: RequestValidationError):
        # Invalid numbers/Unicode can be present in raw Pydantic inputs. Do not echo them.
        def safe(value):
            return value.encode("utf-8", "replace").decode("utf-8") if isinstance(value, str) else value

        return JSONResponse({"detail": [
            {"loc": [safe(part) for part in item["loc"]], "msg": safe(item["msg"]), "type": item["type"]}
            for item in error.errors()
        ]}, status_code=422)

    @app.exception_handler(DBAPIError)
    @app.exception_handler(PoolTimeout)
    @app.exception_handler(OSError)
    async def database_unavailable(_request: Request, error: Exception):
        logger.warning("Database request failed: %s", type(error).__name__)
        return JSONResponse({"detail": "Database unavailable"}, status_code=503,
                            headers={"Retry-After": "1"})

    @app.get("/health", dependencies=[Depends(require_api_key)], include_in_schema=False)
    async def health(request: Request):
        try:
            if request.app.state.db is not None:
                await request.app.state.db.ping()
        except (SQLAlchemyError, OSError):
            raise HTTPException(503, "Database unavailable") from None
        return {"status": "ok"}

    return app


app = create_app()
