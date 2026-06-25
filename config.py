"""
Configuration management for the Distributed AI Orchestrator.
"""
from pydantic_settings import BaseSettings
from pydantic import Field
from typing import Optional
from functools import lru_cache


class KafkaSettings(BaseSettings):
    """Kafka connection settings."""
    bootstrap_servers: str = Field(default="localhost:9092", alias="KAFKA_BOOTSTRAP_SERVERS")
    group_id: str = Field(default="ai-orchestrator", alias="KAFKA_GROUP_ID")
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = True

    class Config:
        env_prefix = "KAFKA_"


class OllamaSettings(BaseSettings):
    """Ollama LLM settings."""
    base_url: str = Field(default="http://localhost:11434", alias="OLLAMA_BASE_URL")
    planner_model: str = Field(default="llama2", alias="OLLAMA_PLANNER_MODEL")
    researcher_model: str = Field(default="mistral", alias="OLLAMA_RESEARCHER_MODEL")
    coder_model: str = Field(default="codellama", alias="OLLAMA_CODER_MODEL")
    summarizer_model: str = Field(default="llama2", alias="OLLAMA_SUMMARIZER_MODEL")
    timeout: int = 120

    class Config:
        env_prefix = "OLLAMA_"


class AgentSettings(BaseSettings):
    """Agent configuration."""
    timeout_seconds: int = Field(default=120, alias="AGENT_TIMEOUT_SECONDS")
    max_retries: int = Field(default=3, alias="MAX_RETRIES")

    class Config:
        env_prefix = "AGENT_"


class Settings(BaseSettings):
    """Main application settings."""
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    ollama: OllamaSettings = Field(default_factory=OllamaSettings)
    agent: AgentSettings = Field(default_factory=AgentSettings)
    
    state_store_path: str = Field(default="./data/state.db", alias="STATE_STORE_PATH")
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    log_format: str = Field(default="json", alias="LOG_FORMAT")

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"


@lru_cache()
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()


# Topic names
class Topics:
    """Kafka topic names."""
    TASKS = "orchestrator.tasks"
    PLANNER = "orchestrator.planner"
    RESEARCH = "orchestrator.research"
    CODE = "orchestrator.code"
    SUMMARIZE = "orchestrator.summarize"
    RESULTS = "orchestrator.results"
    EVENTS = "orchestrator.events"
    DEAD_LETTER = "orchestrator.dead-letter"

