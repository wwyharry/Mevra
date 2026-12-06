FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml README.md alembic.ini ./
COPY migrations ./migrations
COPY src ./src
COPY deploy/docker_entrypoint.py ./deploy/docker_entrypoint.py

RUN pip install --upgrade pip && pip install ".[onnx]"

EXPOSE 8760

ENTRYPOINT ["python", "deploy/docker_entrypoint.py"]
