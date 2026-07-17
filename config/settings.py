from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    kafka_bootstrap_servers: str = "kafka:29092"
    raw_events_topic: str = "raw_user_activities"
    processed_metrics_topic: str = "processed_user_metrics"
    dlq_topic: str = "dlq_user_activities"
    kafka_consumer_group_id: str = "user_activity_processor_group"

    db_host: str = "db"
    db_port: int = 5432
    db_user: str = "user"
    db_password: str = "password"
    db_name: str = "user_metrics_db"

    service_port: int = 8000
    log_level: str = "INFO"

    @property
    def db_dsn(self) -> str:
        return (
            f"dbname={self.db_name} user={self.db_user} password={self.db_password} "
            f"host={self.db_host} port={self.db_port}"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
