import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()

@dataclass(frozen=True)
class Settings:
    api_base_url: str = os.getenv("API_BASE_URL", "https://api.worldbank.org/v2")
    timeout_connect: int = int(os.getenv("HTTP_TIMEOUT_CONNECT", "5"))
    timeout_read: int = int(os.getenv("HTTP_TIMEOUT_READ", "15"))
    max_retries: int = int(os.getenv("HTTP_MAX_RETRIES", "3"))

settings = Settings()