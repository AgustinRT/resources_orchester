"""
Application configuration (pydantic-settings), loaded ONCE at startup by the composition root.

Sources, highest priority first:
  1. Values passed explicitly to the constructor (tests inject settings this way).
  2. Process environment variables.
  3. The dotenv files below, located relative to THIS module (never relative to the
     current working directory, so the service behaves the same wherever it is started).
     Missing files are ignored, e.g. when the package is installed in an image and all
     configuration comes from the environment.

Nothing else in the code base reads os.environ or dotenv files.
"""
from pathlib import Path
from typing import Annotated, List, Literal, Optional

from pydantic import AliasChoices, BaseModel, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict
from sqlalchemy.engine import URL

_PACKAGE_DIR = Path(__file__).resolve().parents[2]        # src/resources_orchester
PROJECT_ROOT = _PACKAGE_DIR.parents[1]                    # repository root (source checkout)

DATABASE_ENV_FILE = PROJECT_ROOT / ".env"
KAFKA_ENV_FILE = _PACKAGE_DIR / "infrastructure" / "messaging" / ".env.messaging.dev"
API_ENV_FILE = _PACKAGE_DIR / "infrastructure" / "api_router" / ".env.api"
EMBEDDING_ENV_FILE = _PACKAGE_DIR / "infrastructure" / "persistence" / "embeddings" / ".env.embedding"
PENDING_RESOURCES_DEFAULT_DIR = _PACKAGE_DIR.parent / "temp_resource" / "persist_pending"   # src/temp_resource/persist_pending
PENDING_MESSAGES_DEFAULT_DIR = _PACKAGE_DIR.parent / "temp_resource" / "message_pending"    # src/temp_resource/message_pending
# Web page (/root_view): templates and static files, located relative to the package (never to the CWD).
WEB_RESOURCES_DIR = _PACKAGE_DIR.parent / "resources" / "web_resources"                  # src/resources/web_resources
WEB_TEMPLATES_DIR = WEB_RESOURCES_DIR / "templates"
WEB_STATIC_DIR = WEB_RESOURCES_DIR / "static"
# src/temp_resource/samples_logic/applications_object/sample_applications.json
SAMPLE_APPLICATIONS_DEFAULT_FILE = (_PACKAGE_DIR.parent / "temp_resource" / "samples_logic" / "applications_object"
                                    / "sample_applications.json")


class DatabaseSettings(BaseSettings):
    """
    PostgreSQL connection and pool. Env vars: POSTGRES_* (port also accepts legacy PORT).

    ``user``, ``password`` and ``db`` are optional so the service can start without a database
    (e.g. a sandbox without ``.env``): it then runs in degraded mode and reports PostgreSQL as
    "not configured" (see bootstrap/dependency_monitor.py).
    """
    model_config = SettingsConfigDict(env_prefix="POSTGRES_", env_file=DATABASE_ENV_FILE,
                                      extra="ignore", populate_by_name=True)

    host: str = "localhost"
    port: int = Field(5432, validation_alias=AliasChoices("POSTGRES_PORT", "PORT"))
    user: Optional[str] = None
    password: Optional[SecretStr] = None
    db: Optional[str] = None
    pool_size: int = Field(5, ge=1)
    max_overflow: int = Field(10, ge=0)
    pool_timeout_seconds: float = Field(30.0, gt=0)
    pool_pre_ping: bool = True
    connect_timeout_seconds: int = Field(5, ge=1)   # libpq default is "wait forever"

    def missing_settings(self) -> List[str]:
        """Env vars that must be set before a connection can be attempted ([] = configured)."""
        return [f"POSTGRES_{name.upper()}" for name in ("user", "password", "db") if getattr(self, name) is None]

    @property
    def is_configured(self) -> bool:
        return not self.missing_settings()

    def sqlalchemy_url(self) -> URL:
        return URL.create("postgresql+psycopg", username=self.user,
                          password=self.password.get_secret_value() if self.password is not None else None,
                          host=self.host, port=self.port, database=self.db)


class KafkaSettings(BaseSettings):
    """Kafka clients. Env vars: KAFKA_* (topic lists are comma separated: "update,delete,create")."""
    model_config = SettingsConfigDict(env_prefix="KAFKA_", env_file=KAFKA_ENV_FILE, extra="ignore")

    bootstrap_servers: str = "localhost:9092"
    consumer_group_id: str = "mcps"
    producer_topics: Annotated[List[str], NoDecode] = ["update", "delete", "create"]
    consumer_topics: Annotated[List[str], NoDecode] = ["report"]
    update_topic: str = "update"
    request_timeout_ms: int = Field(40_000, gt=0)
    consumer_retry_backoff_seconds: float = Field(5.0, gt=0)
    outbox_poll_interval_seconds: float = Field(1.0, gt=0)
    outbox_batch_size: int = Field(100, ge=1)

    @field_validator("producer_topics", "consumer_topics", mode="before")
    @classmethod
    def _split_comma_separated(cls, value):
        if isinstance(value, str):
            return [topic.strip() for topic in value.split(",") if topic.strip()]
        return value

    @model_validator(mode="after")
    def _update_topic_is_a_producer_topic(self):
        if self.update_topic not in self.producer_topics:
            raise ValueError(f"update_topic '{self.update_topic}' must be one of producer_topics {self.producer_topics}")
        return self


class ApiSettings(BaseSettings):
    """HTTP routes. Env vars: API_PREFIX, API_NEW_RESOURCE, API_SEARCH_RESOURCE, API_NEW_RESOURCE_ACCESS,
    API_SEARCH_RESOURCE_ACCESS, API_SIMILAR_RESOURCE_ACCESS."""
    model_config = SettingsConfigDict(env_prefix="API_", env_file=API_ENV_FILE, extra="ignore")

    prefix: str = "/v1/resources"
    new_resource: str = "/{id_user}/messages/create"
    search_resource: str = "/search"
    new_resource_access: str = "/access"
    search_resource_access: str = "/access"
    similar_resource_access: str = "/access/similar"


class EmbeddingSettings(BaseSettings):
    """
    AI model that builds the embeddings. Env vars: EMBEDDING_PROVIDER, EMBEDDING_MODEL,
    EMBEDDING_API_KEY, EMBEDDING_BASE_URL, EMBEDDING_TIMEOUT_SECONDS.
    Switching model = changing these values (see persistence/embeddings/embedding_factory.py).
    The API key must come from the environment: never write it in the (committed) dotenv file.
    """
    model_config = SettingsConfigDict(env_prefix="EMBEDDING_", env_file=EMBEDDING_ENV_FILE, extra="ignore")

    provider: Literal["voyage", "ollama"] = "voyage"
    model: str = Field("voyage-3.5", min_length=1)
    api_key: Optional[SecretStr] = None
    base_url: Optional[str] = None          # None = the provider's default URL
    timeout_seconds: float = Field(30.0, gt=0)

    @field_validator("api_key", "base_url", mode="before")
    @classmethod
    def _empty_means_not_set(cls, value):
        return None if isinstance(value, str) and not value.strip() else value


class ResourceAccessSettings(BaseSettings):
    """
    Values used by the resource-access searches (definable, not hard-coded in the logic).
    Env vars: RESOURCE_ACCESS_LIST_LIMIT, RESOURCE_ACCESS_SIMILARITY_LIMIT, RESOURCE_ACCESS_MIN_SIMILARITY.
    """
    model_config = SettingsConfigDict(env_prefix="RESOURCE_ACCESS_", env_file=API_ENV_FILE, extra="ignore")

    list_limit: int = Field(10, ge=1)                     # max accesses returned by username/resource
    similarity_limit: int = Field(10, ge=1)               # max accesses returned by similarity
    min_similarity: float = Field(0.75, ge=0.0, le=1.0)   # minimum cosine similarity (0.75 = 75 %)


class HealthSettings(BaseSettings):
    """
    Availability checks of PostgreSQL and Kafka (bootstrap/dependency_monitor.py).
    Env vars: HEALTH_CHECK_TIMEOUT_SECONDS, HEALTH_RECHECK_INTERVAL_SECONDS.
    """
    model_config = SettingsConfigDict(env_prefix="HEALTH_", extra="ignore")

    check_timeout_seconds: float = Field(5.0, gt=0)       # max time of one check (also bounds startup)
    recheck_interval_seconds: float = Field(10.0, gt=0)   # how often the checks are repeated in background


class PendingResourceSettings(BaseSettings):
    """
    Alternative persistence used while PostgreSQL is unavailable (infrastructure/persistence/pending).
    Env var: PENDING_RESOURCES_DIR (a relative path is taken from the project root, never from the CWD).
    """
    model_config = SettingsConfigDict(env_prefix="PENDING_RESOURCES_", extra="ignore")

    dir: Path = PENDING_RESOURCES_DEFAULT_DIR

    @field_validator("dir", mode="after")
    @classmethod
    def _relative_to_the_project(cls, value: Path) -> Path:
        return value if value.is_absolute() else PROJECT_ROOT / value


class PendingMessageSettings(BaseSettings):
    """
    Alternative messaging used while the Kafka broker is unavailable (infrastructure/messaging/pending).
    Env var: PENDING_MESSAGES_DIR (a relative path is taken from the project root, never from the CWD).
    """
    model_config = SettingsConfigDict(env_prefix="PENDING_MESSAGES_", extra="ignore")

    dir: Path = PENDING_MESSAGES_DEFAULT_DIR

    @field_validator("dir", mode="after")
    @classmethod
    def _relative_to_the_project(cls, value: Path) -> Path:
        return value if value.is_absolute() else PROJECT_ROOT / value


class SampleApplicationSettings(BaseSettings):
    """
    Registered applications used to validate new resources while PostgreSQL is unavailable
    (infrastructure/persistence/samples). Env var: SAMPLE_APPLICATIONS_FILE (a relative path is taken from the
    project root, never from the CWD).
    """
    model_config = SettingsConfigDict(env_prefix="SAMPLE_APPLICATIONS_", extra="ignore")

    file: Path = SAMPLE_APPLICATIONS_DEFAULT_FILE

    @field_validator("file", mode="after")
    @classmethod
    def _relative_to_the_project(cls, value: Path) -> Path:
        return value if value.is_absolute() else PROJECT_ROOT / value


class Settings(BaseModel):
    """Aggregate handed to the composition root (create_app / lifespan / providers)."""
    database: DatabaseSettings
    kafka: KafkaSettings
    api: ApiSettings
    embedding: EmbeddingSettings
    resource_access: ResourceAccessSettings
    health: HealthSettings = Field(default_factory=HealthSettings)
    pending_resources: PendingResourceSettings = Field(default_factory=PendingResourceSettings)
    pending_messages: PendingMessageSettings = Field(default_factory=PendingMessageSettings)
    sample_applications: SampleApplicationSettings = Field(default_factory=SampleApplicationSettings)


def load_settings() -> Settings:
    """Reads every settings group from its sources. Called once per application instance."""
    return Settings(database=DatabaseSettings(), kafka=KafkaSettings(), api=ApiSettings(),
                    embedding=EmbeddingSettings(), resource_access=ResourceAccessSettings(),
                    health=HealthSettings(), pending_resources=PendingResourceSettings(),
                    pending_messages=PendingMessageSettings(), sample_applications=SampleApplicationSettings())
