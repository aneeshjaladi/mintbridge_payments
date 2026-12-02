FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY pyproject.toml ./
COPY mintbridge ./mintbridge
RUN pip install .
COPY alembic.ini ./
COPY alembic ./alembic
COPY data ./data
RUN useradd -m app && chown -R app /app
USER app
EXPOSE 8000
CMD ["uvicorn", "mintbridge.asgi:app", "--host", "0.0.0.0", "--port", "8000"]
