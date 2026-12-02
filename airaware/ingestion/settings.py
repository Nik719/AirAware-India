"""Settings from environment variables, with airaware/.env loaded if present."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
# Real env vars (e.g. from docker compose) win. airaware/.env first, then the project root .env.
load_dotenv(ROOT / ".env", override=False)
load_dotenv(ROOT.parent / ".env", override=False)


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


@dataclass(frozen=True)
class Settings:
    openaq_api_key: str = _env("OPENAQ_API_KEY")
    kafka_bootstrap: str = _env("KAFKA_BOOTSTRAP", "localhost:9092")
    kafka_topic: str = _env("KAFKA_TOPIC", "aq.raw.readings")
    s3_bucket: str = _env("S3_BUCKET", "airaware-raw")
    s3_endpoint_url: str | None = _env("S3_ENDPOINT_URL") or None  # empty = real AWS
    aws_region: str = _env("AWS_REGION", "ap-south-1")
    pg_dsn: str = (
        f"host={_env('POSTGRES_HOST', 'localhost')} port={_env('POSTGRES_PORT', '5434')} "
        f"dbname={_env('POSTGRES_DB', 'airaware')} user={_env('POSTGRES_USER', 'airaware')} "
        f"password={_env('POSTGRES_PASSWORD', 'airaware')}"
    )
    cities_file: Path = ROOT / "config" / "cities.yaml"
    state_dir: Path = ROOT / "data"


def get_settings() -> Settings:
    return Settings()


def s3_client(settings: Settings):
    import boto3
    return boto3.client("s3", region_name=settings.aws_region, endpoint_url=settings.s3_endpoint_url)
