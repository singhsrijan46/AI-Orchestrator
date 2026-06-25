"""
Agent Worker - Standalone worker process for distributed execution.

Each worker subscribes to a specific agent topic and processes tasks.
Multiple instances can run for horizontal scaling.
"""
import asyncio
import os
import sys
import signal
from typing import Optional, Dict, Any
import uuid
import structlog

from config import get_settings, Topics
from kafka.consumer import KafkaConsumerClient
from kafka.producer import produce_event
from agents import (
    BaseAgent, AgentMessage, AgentResult, AgentStatus,
    PlannerAgent, ResearcherAgent, CoderAgent, SummarizerAgent
)

logger = structlog.get_logger(__name__)


class AgentWorker:
    """
    Standalone agent worker process.
    
    Subscribes to a Kafka topic and processes tasks using
    a specific agent type.
    """
    
    AGENT_CLASSES = {
        "planner": PlannerAgent,
        "researcher": ResearcherAgent,
        "coder": CoderAgent,
        "summarizer": SummarizerAgent,
    }
    
    AGENT_TOPICS = {
        "planner": Topics.PLANNER,
        "researcher": Topics.RESEARCH,
        "coder": Topics.CODE,
        "summarizer": Topics.SUMMARIZE,
    }
    
    def __init__(self, agent_type: str, instance_id: Optional[str] = None):
        if agent_type not in self.AGENT_CLASSES:
            raise ValueError(f"Unknown agent type: {agent_type}. "
                           f"Available: {list(self.AGENT_CLASSES.keys())}")
        
        self.agent_type = agent_type
        self.instance_id = instance_id or f"{agent_type}-{uuid.uuid4().hex[:8]}"
        self.settings = get_settings()
        
        # Initialize agent
        agent_class = self.AGENT_CLASSES[agent_type]
        self.agent: BaseAgent = agent_class()
        
        # Topic to subscribe to
        self.topic = self.AGENT_TOPICS[agent_type]
        
        # Consumer
        self.consumer = KafkaConsumerClient(
            topics=[self.topic],
            group_id=f"agent-{agent_type}-workers"
        )
        
        # Running state
        self._running = False
        
        logger.info(
            "Agent worker initialized",
            agent_type=agent_type,
            instance_id=self.instance_id,
            topic=self.topic
        )
    
    async def handle_message(self, message: Dict[str, Any]) -> None:
        """
        Handle an incoming task message.
        
        Args:
            message: Kafka message with task details
        """
        value = message.get("value", {})
        event_type = value.get("event_type")
        
        if event_type != "task_assigned":
            logger.debug("Ignoring event", event_type=event_type)
            return
        
        payload = value.get("payload", {})
        task_id = value.get("task_id")
        correlation_id = value.get("correlation_id")
        
        logger.info(
            "Processing task",
            task_id=task_id,
            agent_type=self.agent_type,
            instance_id=self.instance_id
        )
        
        try:
            # Create agent message
            agent_message = AgentMessage(
                task_id=task_id,
                correlation_id=correlation_id,
                content=payload.get("content", ""),
                context=payload.get("context", {}),
                metadata={
                    "worker_instance": self.instance_id,
                    **payload.get("metadata", {})
                }
            )
            
            # Execute agent
            result = await self.agent.execute(agent_message)
            
            # Publish result
            await self._publish_result(result, correlation_id)
            
            logger.info(
                "Task completed",
                task_id=task_id,
                status=result.status,
                execution_time_ms=result.execution_time_ms
            )
            
        except Exception as e:
            logger.error(
                "Task processing failed",
                task_id=task_id,
                error=str(e),
                exc_info=True
            )
            
            # Publish failure
            await produce_event(
                topic=Topics.RESULTS,
                event_type="task_failed",
                payload={
                    "agent_type": self.agent_type,
                    "instance_id": self.instance_id,
                    "error": str(e),
                },
                task_id=task_id,
                correlation_id=correlation_id
            )
    
    async def _publish_result(
        self,
        result: AgentResult,
        correlation_id: Optional[str]
    ) -> None:
        """Publish agent result to results topic."""
        await produce_event(
            topic=Topics.RESULTS,
            event_type="task_completed" if result.status == AgentStatus.COMPLETED else "task_failed",
            payload={
                "agent_name": result.agent_name,
                "status": result.status,
                "output": result.output,
                "error": result.error,
                "execution_time_ms": result.execution_time_ms,
                "metadata": {
                    **result.metadata,
                    "worker_instance": self.instance_id,
                }
            },
            task_id=result.task_id,
            correlation_id=correlation_id
        )
    
    async def start(self) -> None:
        """Start the worker."""
        self._running = True
        
        logger.info(
            "Starting agent worker",
            agent_type=self.agent_type,
            instance_id=self.instance_id,
            topic=self.topic
        )
        
        try:
            await self.consumer.consume(self.handle_message)
        except asyncio.CancelledError:
            logger.info("Worker cancelled")
        finally:
            self._running = False
            logger.info("Worker stopped")
    
    def stop(self) -> None:
        """Stop the worker."""
        self._running = False
        self.consumer.stop()


async def run_worker(agent_type: str) -> None:
    """
    Run an agent worker.
    
    Sets up signal handlers and starts the worker loop.
    
    Args:
        agent_type: Type of agent to run
    """
    worker = AgentWorker(agent_type)
    
    # Signal handling
    loop = asyncio.get_event_loop()
    
    def signal_handler():
        logger.info("Received shutdown signal")
        worker.stop()
    
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, signal_handler)
    
    try:
        await worker.start()
    except Exception as e:
        logger.error("Worker error", error=str(e), exc_info=True)
        raise


def main():
    """CLI entry point for running a worker."""
    import argparse
    
    parser = argparse.ArgumentParser(description="Run an agent worker")
    parser.add_argument(
        "agent_type",
        choices=["planner", "researcher", "coder", "summarizer"],
        help="Type of agent to run"
    )
    parser.add_argument(
        "--instance-id",
        help="Unique instance ID (auto-generated if not provided)"
    )
    
    args = parser.parse_args()
    
    # Configure logging
    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.dev.ConsoleRenderer(colors=True)
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
    )
    
    asyncio.run(run_worker(args.agent_type))


if __name__ == "__main__":
    main()

