# Image for the stream producer and consumer (same code, different command).
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ingestion/ ingestion/
COPY config/ config/
# Secrets come from the environment at run time (docker compose env_file), never baked in.
CMD ["python", "-m", "ingestion.producer"]
