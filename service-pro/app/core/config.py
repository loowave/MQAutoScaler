"""Настройки сервиса из переменных окружения (и файла .env, если он есть)."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

SERVICE_ROOT = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "MQAutoScaler PRO research service"
    app_version: str = "1.1.0"
    database_url: str = Field(
        default="sqlite:///./mqautoscaler.db",
        description="Строка подключения SQLAlchemy; в Docker Compose это PostgreSQL",
    )
    jwt_secret: SecretStr = Field(description="Секрет для подписи JWT; только из окружения, не из Git")
    jwt_algorithm: str = "HS256"
    access_token_minutes: int = Field(default=60, gt=0)
    models_dir: Path = SERVICE_ROOT / "models"
    admin_usernames: str = Field(
        default="",
        description="Имена пользователей через запятую, которые при регистрации получают роль администратора",
    )

    @property
    def admins(self) -> set[str]:
        return {name.strip() for name in self.admin_usernames.split(",") if name.strip()}

    @field_validator("jwt_secret")
    @classmethod
    def long_enough(cls, value: SecretStr) -> SecretStr:
        if len(value.get_secret_value()) < 32:
            raise ValueError("JWT_SECRET должен быть не короче 32 символов: openssl rand -hex 32")
        return value


@lru_cache
def get_settings() -> Settings:
    return Settings()  # jwt_secret обязателен и берётся из окружения
