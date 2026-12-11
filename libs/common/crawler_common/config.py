"""Environment-driven configuration shared by every service.

Nothing here has a credential default: POSTGRES_PASSWORD must come from the
environment (a Compose .env file locally, a Kubernetes Secret in the cluster).
"""

import socket

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

TOPIC_SUBMISSIONS = "crawl.submissions"
TOPIC_JOBS = "crawl.jobs"
TOPIC_DISCOVERED = "crawl.discovered"
TOPIC_DLQ = "crawl.dlq"

GROUP_SCHEDULER = "scheduler"
GROUP_WORKERS = "crawler-workers"


class CommonSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore")

    service_name: str = "crawler"
    app_version: str = "dev"
    log_level: str = "INFO"
    pod_name: str = Field(default_factory=socket.gethostname)

    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_db: str = "crawler"
    postgres_user: str = "crawler"
    postgres_password: str
    db_pool_min: int = 1
    db_pool_max: int = 10

    kafka_bootstrap_servers: str = "kafka:9092"

    @property
    def dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )
