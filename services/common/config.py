from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    nats_url: str = "nats://nats:4222"
    kafka_bootstrap: str = "kafka:9092"
    rabbitmq_url: str = "amqp://admin:admin@rabbitmq:5672/"
    num_drivers: int = 20
    num_riders: int = 10
    trip_duration_seconds: int = 30
    request_rate_per_minute: int = 6

    class Config:
        env_file = ".env"


settings = Settings()
