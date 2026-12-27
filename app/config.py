from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "Tomato Live"
    app_env: str = "development"
    port: int = 8000

    # Auth
    jwt_secret: str = "dev-secret-change-in-production-32bytes"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440
    admin_email: str = "admin@tomato.demo"
    admin_password: str = "AdminPass123!"
    demo_password: str = "DemoPass123!"

    # Postgres & Redis
    database_url: str = "postgresql+asyncpg://tomato:tomato@localhost:5439/tomato_live"
    redis_url: str = "redis://localhost:6389/0"

    # Payment webhook
    payment_webhook_secret: str = "whsec_aiopen_r2_test"
    payment_webhook_tolerance_seconds: int = 300

    # Eval hooks
    enable_eval_hooks: bool = True

    # Dispatch & Location
    rider_offline_seconds: int = 60
    offer_timeout_seconds: int = 30
    dispatch_initial_radius_km: float = 5.0
    dispatch_max_radius_km: float = 25.0
    batching_max_pickup_distance_km: float = 2.0
    batching_max_dropoff_distance_km: float = 4.0

    # Rate Limiting (Bonus & Security)
    rate_limit_enabled: bool = True
    rate_limit_requests_per_minute: int = 6000
    location_ping_rate_limit_per_minute: int = 600
    webhook_rate_limit_per_minute: int = 6000
    auth_rate_limit_per_minute: int = 20
    ai_support_rate_limit_per_minute: int = 30
    trusted_proxy_cidrs: str = "127.0.0.0/8,::1/128,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16"

    # Timeouts, Observability & Resilience
    db_statement_timeout_ms: int = 10000
    db_command_timeout_seconds: float = 10.0
    redis_socket_timeout_seconds: float = 5.0
    log_level: str = "INFO"
    otel_enabled: bool = False
    otel_service_name: str = "tomato-live"
    otel_exporter_otlp_endpoint: str = ""
    circuit_breaker_failure_threshold: int = 3
    circuit_breaker_recovery_seconds: int = 60

    # AI Support (Meta Official Model API — OpenAI-compatible)
    llm_api_key: str = ""
    model_api_key: str = ""
    meta_api_key: str = ""
    llm_base_url: str = "https://api.meta.ai/v1"
    llm_model: str = "muse-spark-1.3"
    llm_timeout_seconds: float = 15.0
    llm_total_budget_seconds: float = 10.0

    @property
    def effective_llm_api_key(self) -> str:
        return self.llm_api_key or self.model_api_key or self.meta_api_key


@lru_cache
def get_settings() -> Settings:
    return Settings()
