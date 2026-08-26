"""Application configuration loaded from environment variables."""

import os
from pathlib import Path

from dotenv import load_dotenv

env_path = Path(__file__).parent.parent.parent / ".env"
load_dotenv(dotenv_path=env_path)


class Settings:
    """Typed settings for the realtime API."""

    ENVIRONMENT: str = os.getenv("ENVIRONMENT", "development")
    LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO")
    REDIS_URL: str = os.getenv("REDIS_URL", "redis://localhost:6379")

    # Used when WebSocket connects without ?tenant_id= / ?user_id= (auth disabled for learning)
    DEFAULT_TENANT_ID: str = os.getenv(
        "DEFAULT_TENANT_ID", "00000000-0000-4000-8000-000000000001"
    )
    DEFAULT_USER_ID: str = os.getenv(
        "DEFAULT_USER_ID", "00000000-0000-4000-8000-000000000002"
    )

    @property
    def is_development(self) -> bool:
        return self.ENVIRONMENT == "development"


settings = Settings()
