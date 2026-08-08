"""
Configuration management for the Distributed AI Orchestrator.
"""

from functools import lru_cache
from typing import Optional

from pydantic import Field
from pydantic_settings import BaseSettings


class KafkaSettings(BaseSettings):
    """Kafka connection settings."""

    bootstrap_servers: str = Field(default="localhost:9092", alias="KAFKA_BOOTSTRAP_SERVERS")
    group_id: str = Field(default="ai-orchestrator", alias="KAFKA_GROUP_ID")
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = True

    class Config:
        env_prefix = "KAFKA_"


class LLMSettings(BaseSettings):
    """LLM configuration settings."""

    # Default provider for all agents unless overridden
    default_provider: str = Field(default="ollama", alias="LLM_DEFAULT_PROVIDER")
    
    # Provider-specific keys
    openai_api_key: Optional[str] = Field(default=None, alias="OPENAI_API_KEY")
    anthropic_api_key: Optional[str] = Field(default=None, alias="ANTHROPIC_API_KEY")
    
    # Ollama settings
    base_url: str = Field(default="http://localhost:11434", alias="OLLAMA_BASE_URL")

    # Models and specific providers
    planner_model: str = Field(default="llama2", alias="OLLAMA_PLANNER_MODEL")
    planner_provider: Optional[str] = Field(default=None, alias="PLANNER_LLM_PROVIDER")
    
    researcher_model: str = Field(default="mistral", alias="OLLAMA_RESEARCHER_MODEL")
    researcher_provider: Optional[str] = Field(default=None, alias="RESEARCHER_LLM_PROVIDER")
    
    coder_model: str = Field(default="codellama", alias="OLLAMA_CODER_MODEL")
    coder_provider: Optional[str] = Field(default=None, alias="CODER_LLM_PROVIDER")
    
    summarizer_model: str = Field(default="llama2", alias="OLLAMA_SUMMARIZER_MODEL")
    summarizer_provider: Optional[str] = Field(default=None, alias="SUMMARIZER_LLM_PROVIDER")
    
    timeout: int = 120

    class Config:
        env_prefix = "LLM_"


class AgentSettings(BaseSettings):
    """Agent configuration."""

    timeout_seconds: int = Field(default=120, alias="AGENT_TIMEOUT_SECONDS")
    max_retries: int = Field(default=3, alias="MAX_RETRIES")

    class Config:
        env_prefix = "AGENT_"


class Settings(BaseSettings):
    """Main application settings."""

    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    llm: LLMSettings = Field(default_factory=LLMSettings)
    # alias for backward compatibility
    @property
    def ollama(self) -> LLMSettings:
        return self.llm
        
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
