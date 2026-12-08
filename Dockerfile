FROM python:3.12-slim AS base
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY pyproject.toml ./
COPY payment_service ./payment_service
RUN pip install . && useradd --create-home --uid 10001 appuser
COPY alembic.ini ./
COPY migrations ./migrations
USER appuser

FROM base AS test
USER root
RUN pip install '.[test]'
COPY tests ./tests
USER appuser
CMD ["python", "-m", "pytest", "-q"]

FROM base AS runtime
CMD ["uvicorn", "payment_service.api:app", "--host", "0.0.0.0", "--port", "8000", "--limit-concurrency", "256"]
