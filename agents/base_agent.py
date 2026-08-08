"""
Base Agent class for all specialized AI agents.
"""

import asyncio
import uuid
from abc import ABC, abstractmethod
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional, Type

import structlog
from langchain import hub
from langchain.agents import AgentExecutor, create_react_agent
from langchain.chains import LLMChain
from langchain.prompts import PromptTemplate
from langchain.tools import BaseTool
from pydantic import BaseModel, Field

from config import get_settings

logger = structlog.get_logger(__name__)


class AgentStatus(str, Enum):
    """Agent execution status."""

    IDLE = "idle"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    TIMEOUT = "timeout"


class AgentMessage(BaseModel):
    """Message structure for agent communication."""

    task_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    correlation_id: Optional[str] = None
    parent_task_id: Optional[str] = None
    content: str
    context: Dict[str, Any] = Field(default_factory=dict)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    timestamp: datetime = Field(default_factory=datetime.utcnow)

    class Config:
        json_encoders = {datetime: lambda v: v.isoformat()}


class AgentResult(BaseModel):
    """Result from agent execution."""

    task_id: str
    agent_name: str
    status: AgentStatus
    output: Any
    error: Optional[str] = None
    execution_time_ms: int
    metadata: Dict[str, Any] = Field(default_factory=dict)
    timestamp: datetime = Field(default_factory=datetime.utcnow)

    class Config:
        json_encoders = {datetime: lambda v: v.isoformat()}


class BaseAgent(ABC):
    """
    Abstract base class for all AI agents.

    Provides common functionality:
    - LLM initialization via Ollama
    - Tool management
    - Execution lifecycle
    - Logging and metrics
    """

    name: str = "base_agent"
    description: str = "Base agent class"
    model_name: str = "llama2"

    def __init__(
        self,
        model_name: Optional[str] = None,
        tools: Optional[List[BaseTool]] = None,
        temperature: float = 0.7,
        max_tokens: int = 2048,
    ):
        self.settings = get_settings()
        self._model_name = model_name or self.model_name
        
        provider_attr = f"{self.name}_provider"
        self._provider = getattr(self.settings.llm, provider_attr, None) or self.settings.llm.default_provider
        
        self._tools = tools or []
        self._temperature = temperature
        self._max_tokens = max_tokens
        self._llm: Optional[Any] = None
        self._status = AgentStatus.IDLE

        logger.info("Agent initialized", agent=self.name, model=self._model_name, provider=self._provider)

    @property
    def llm(self) -> Any:
        """Lazy initialization of the LLM."""
        if self._llm is None:
            if self._provider == "openai":
                from langchain_openai import ChatOpenAI
                self._llm = ChatOpenAI(
                    api_key=self.settings.llm.openai_api_key,
                    model=self._model_name,
                    temperature=self._temperature,
                    max_tokens=self._max_tokens,
                )
            elif self._provider == "anthropic":
                from langchain_anthropic import ChatAnthropic
                self._llm = ChatAnthropic(
                    api_key=self.settings.llm.anthropic_api_key,
                    model_name=self._model_name,
                    temperature=self._temperature,
                    max_tokens=self._max_tokens,
                )
            else:
                from langchain_community.llms import Ollama
                self._llm = Ollama(
                    base_url=self.settings.llm.base_url,
                    model=self._model_name,
                    temperature=self._temperature,
                    num_predict=self._max_tokens,
                )
        return self._llm

    @property
    def status(self) -> AgentStatus:
        """Current agent status."""
        return self._status

    @property
    def tools(self) -> List[BaseTool]:
        """Available tools for this agent."""
        return self._tools

    def add_tool(self, tool: BaseTool) -> None:
        """Add a tool to the agent."""
        self._tools.append(tool)
        logger.debug("Tool added", agent=self.name, tool=tool.name)

    def set_tools(self, tools: List[BaseTool]) -> None:
        """Set the agent's tools."""
        self._tools = tools
        logger.debug("Tools set", agent=self.name, count=len(tools))

    @abstractmethod
    def get_system_prompt(self) -> str:
        """
        Return the system prompt for this agent.

        Override in subclasses to define agent behavior.
        """
        pass

    @abstractmethod
    async def process(self, message: AgentMessage) -> AgentResult:
        """
        Process an incoming message.

        Args:
            message: The message to process

        Returns:
            AgentResult with the processing outcome
        """
        pass

    async def execute(self, message: AgentMessage) -> AgentResult:
        """
        Execute the agent with lifecycle management.

        Handles status updates, timing, and error handling.
        """
        start_time = datetime.utcnow()
        self._status = AgentStatus.PROCESSING

        logger.info("Agent execution started", agent=self.name, task_id=message.task_id)

        try:
            # Run processing with timeout
            result = await asyncio.wait_for(
                self.process(message), timeout=self.settings.agent.timeout_seconds
            )

            self._status = AgentStatus.COMPLETED
            return result

        except asyncio.TimeoutError:
            self._status = AgentStatus.TIMEOUT
            execution_time = int((datetime.utcnow() - start_time).total_seconds() * 1000)

            logger.error(
                "Agent execution timed out",
                agent=self.name,
                task_id=message.task_id,
                timeout=self.settings.agent.timeout_seconds,
            )

            return AgentResult(
                task_id=message.task_id,
                agent_name=self.name,
                status=AgentStatus.TIMEOUT,
                output=None,
                error=f"Execution timed out after {self.settings.agent.timeout_seconds}s",
                execution_time_ms=execution_time,
            )

        except Exception as e:
            self._status = AgentStatus.FAILED
            execution_time = int((datetime.utcnow() - start_time).total_seconds() * 1000)

            logger.error(
                "Agent execution failed",
                agent=self.name,
                task_id=message.task_id,
                error=str(e),
                exc_info=True,
            )

            return AgentResult(
                task_id=message.task_id,
                agent_name=self.name,
                status=AgentStatus.FAILED,
                output=None,
                error=str(e),
                execution_time_ms=execution_time,
            )

        finally:
            if self._status == AgentStatus.PROCESSING:
                self._status = AgentStatus.IDLE

    def create_chain(self, prompt_template: str) -> LLMChain:
        """
        Create a LangChain LLMChain with the given prompt.

        Args:
            prompt_template: The prompt template string

        Returns:
            Configured LLMChain
        """
        prompt = PromptTemplate.from_template(prompt_template)
        return LLMChain(llm=self.llm, prompt=prompt)

    def create_agent_executor(self) -> Optional[AgentExecutor]:
        """
        Create an agent executor with tools.

        Returns:
            AgentExecutor if tools are available, None otherwise
        """
        if not self._tools:
            return None

        # Use ReAct prompt
        prompt = hub.pull("hwchase17/react")

        agent = create_react_agent(llm=self.llm, tools=self._tools, prompt=prompt)

        return AgentExecutor(
            agent=agent,
            tools=self._tools,
            verbose=True,
            handle_parsing_errors=True,
            max_iterations=10,
        )

    def __repr__(self) -> str:
        return f"<{self.__class__.__name__}(name={self.name}, model={self._model_name})>"
