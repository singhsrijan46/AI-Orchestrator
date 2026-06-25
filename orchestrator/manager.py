"""
Task Manager - Central orchestration component.
"""
import asyncio
import json
from typing import Any, Dict, List, Optional, Callable, Awaitable
from datetime import datetime
from enum import Enum
import uuid
import structlog
from pydantic import BaseModel, Field

from config import get_settings, Topics
from kafka.producer import KafkaProducerClient, produce_event
from kafka.consumer import KafkaConsumerClient
from agents import (
    BaseAgent, AgentMessage, AgentResult, AgentStatus,
    PlannerAgent, ResearcherAgent, CoderAgent, SummarizerAgent
)
from .state_store import StateStore, TaskEvent
from .router import AgentRouter

logger = structlog.get_logger(__name__)


class TaskStatus(str, Enum):
    """Task execution status."""
    CREATED = "created"
    PLANNING = "planning"
    PLANNED = "planned"
    IN_PROGRESS = "in_progress"
    COLLECTING = "collecting"
    SUMMARIZING = "summarizing"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class SubTaskInfo(BaseModel):
    """Information about a subtask."""
    id: str
    title: str
    agent_type: str
    status: TaskStatus = TaskStatus.CREATED
    dependencies: List[str] = Field(default_factory=list)
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None


class Task(BaseModel):
    """A task being orchestrated."""
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    content: str
    status: TaskStatus = TaskStatus.CREATED
    context: Dict[str, Any] = Field(default_factory=dict)
    
    # Planning
    plan: Optional[Dict[str, Any]] = None
    subtasks: List[SubTaskInfo] = Field(default_factory=list)
    
    # Results
    results: Dict[str, Any] = Field(default_factory=dict)
    final_output: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    
    # Timestamps
    created_at: datetime = Field(default_factory=datetime.utcnow)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }


class TaskManager:
    """
    Central task orchestration manager.
    
    Responsibilities:
    - Create and manage tasks
    - Coordinate agent execution
    - Track task progress via events
    - Handle task completion and failure
    """
    
    def __init__(
        self,
        state_store: Optional[StateStore] = None,
        producer: Optional[KafkaProducerClient] = None
    ):
        self.settings = get_settings()
        self.state_store = state_store or StateStore()
        self.producer = producer or KafkaProducerClient()
        self.router = AgentRouter()
        
        # Active tasks
        self._tasks: Dict[str, Task] = {}
        
        # Agent instances
        self._agents: Dict[str, BaseAgent] = {
            "planner": PlannerAgent(),
            "researcher": ResearcherAgent(),
            "coder": CoderAgent(),
            "summarizer": SummarizerAgent(),
        }
        
        # Callbacks
        self._on_task_complete: Optional[Callable[[Task], Awaitable[None]]] = None
        self._on_task_failed: Optional[Callable[[Task, str], Awaitable[None]]] = None
        
        logger.info("TaskManager initialized")
    
    def set_completion_callback(self, callback: Callable[[Task], Awaitable[None]]) -> None:
        """Set callback for task completion."""
        self._on_task_complete = callback
    
    def set_failure_callback(self, callback: Callable[[Task, str], Awaitable[None]]) -> None:
        """Set callback for task failure."""
        self._on_task_failed = callback
    
    async def create_task(self, content: str, context: Optional[Dict[str, Any]] = None) -> Task:
        """
        Create a new task for orchestration.
        
        Args:
            content: The task description/request
            context: Optional additional context
            
        Returns:
            Created Task object
        """
        task = Task(
            content=content,
            context=context or {}
        )
        
        self._tasks[task.id] = task
        
        # Record event
        await self._record_event(task.id, "task_created", {
            "content": content,
            "context": context
        })
        
        # Publish to Kafka
        await produce_event(
            topic=Topics.TASKS,
            event_type="task_created",
            payload=task.model_dump(),
            task_id=task.id
        )
        
        logger.info("Task created", task_id=task.id, content_preview=content[:100])
        
        return task
    
    async def execute_task(self, task: Task) -> Task:
        """
        Execute a task through the full orchestration pipeline.
        
        Pipeline:
        1. Planning - Break down into subtasks
        2. Execution - Run subtasks via specialized agents
        3. Collection - Gather all results
        4. Summarization - Create final output
        
        Args:
            task: The task to execute
            
        Returns:
            Updated task with results
        """
        task.started_at = datetime.utcnow()
        task.status = TaskStatus.PLANNING
        
        try:
            # Phase 1: Planning
            logger.info("Starting planning phase", task_id=task.id)
            task = await self._plan_task(task)
            
            if task.status == TaskStatus.FAILED:
                return task
            
            # Phase 2: Execute subtasks
            logger.info("Starting execution phase", task_id=task.id)
            task = await self._execute_subtasks(task)
            
            if task.status == TaskStatus.FAILED:
                return task
            
            # Phase 3: Summarize
            logger.info("Starting summarization phase", task_id=task.id)
            task = await self._summarize_results(task)
            
            # Complete
            task.status = TaskStatus.COMPLETED
            task.completed_at = datetime.utcnow()
            
            await self._record_event(task.id, "task_completed", {
                "final_output": task.final_output
            })
            
            if self._on_task_complete:
                await self._on_task_complete(task)
            
            logger.info(
                "Task completed",
                task_id=task.id,
                duration_ms=int((task.completed_at - task.started_at).total_seconds() * 1000)
            )
            
            return task
            
        except Exception as e:
            task.status = TaskStatus.FAILED
            task.error = str(e)
            task.completed_at = datetime.utcnow()
            
            await self._record_event(task.id, "task_failed", {
                "error": str(e)
            })
            
            if self._on_task_failed:
                await self._on_task_failed(task, str(e))
            
            logger.error(
                "Task failed",
                task_id=task.id,
                error=str(e),
                exc_info=True
            )
            
            return task
    
    async def _plan_task(self, task: Task) -> Task:
        """Run planning phase."""
        planner = self._agents["planner"]
        
        message = AgentMessage(
            task_id=task.id,
            content=task.content,
            context=task.context
        )
        
        result = await planner.execute(message)
        
        if result.status != AgentStatus.COMPLETED:
            task.status = TaskStatus.FAILED
            task.error = result.error or "Planning failed"
            return task
        
        # Store plan
        task.plan = result.output
        
        # Create subtask info
        for subtask_data in task.plan.get("subtasks", []):
            subtask = SubTaskInfo(
                id=subtask_data["id"],
                title=subtask_data["title"],
                agent_type=subtask_data["agent_type"],
                dependencies=subtask_data.get("dependencies", [])
            )
            task.subtasks.append(subtask)
        
        task.status = TaskStatus.PLANNED
        
        await self._record_event(task.id, "task_planned", {
            "plan": task.plan,
            "subtask_count": len(task.subtasks)
        })
        
        return task
    
    async def _execute_subtasks(self, task: Task) -> Task:
        """Execute all subtasks respecting dependencies."""
        task.status = TaskStatus.IN_PROGRESS
        
        execution_order = task.plan.get("execution_order", [st.id for st in task.subtasks])
        completed_ids = set()
        
        for subtask_id in execution_order:
            # Find subtask
            subtask = next((st for st in task.subtasks if st.id == subtask_id), None)
            if not subtask:
                continue
            
            # Check dependencies
            if not all(dep in completed_ids for dep in subtask.dependencies):
                logger.warning(
                    "Skipping subtask due to unmet dependencies",
                    task_id=task.id,
                    subtask_id=subtask_id,
                    missing_deps=[d for d in subtask.dependencies if d not in completed_ids]
                )
                continue
            
            # Get agent
            agent = self._agents.get(subtask.agent_type)
            if not agent:
                logger.error("Unknown agent type", agent_type=subtask.agent_type)
                continue
            
            subtask.status = TaskStatus.IN_PROGRESS
            subtask.started_at = datetime.utcnow()
            
            # Build context with previous results
            subtask_context = {
                **task.context,
                "original_task": task.content,
                "plan": task.plan,
                "previous_results": task.results,
            }
            
            # Find subtask description from plan
            subtask_data = next(
                (st for st in task.plan.get("subtasks", []) if st["id"] == subtask_id),
                {}
            )
            
            message = AgentMessage(
                task_id=subtask_id,
                correlation_id=task.id,
                parent_task_id=task.id,
                content=subtask_data.get("description", subtask.title),
                context=subtask_context
            )
            
            # Execute
            result = await agent.execute(message)
            
            subtask.completed_at = datetime.utcnow()
            
            if result.status == AgentStatus.COMPLETED:
                subtask.status = TaskStatus.COMPLETED
                subtask.result = result.output
                task.results[subtask_id] = result.output
                completed_ids.add(subtask_id)
                
                await self._record_event(task.id, "subtask_completed", {
                    "subtask_id": subtask_id,
                    "agent": subtask.agent_type,
                    "execution_time_ms": result.execution_time_ms
                })
            else:
                subtask.status = TaskStatus.FAILED
                subtask.error = result.error
                
                await self._record_event(task.id, "subtask_failed", {
                    "subtask_id": subtask_id,
                    "error": result.error
                })
                
                # Continue with other subtasks (graceful degradation)
                logger.warning(
                    "Subtask failed, continuing",
                    task_id=task.id,
                    subtask_id=subtask_id,
                    error=result.error
                )
        
        task.status = TaskStatus.COLLECTING
        return task
    
    async def _summarize_results(self, task: Task) -> Task:
        """Summarize all collected results."""
        task.status = TaskStatus.SUMMARIZING
        
        summarizer = self._agents["summarizer"]
        
        # Build comprehensive context
        context = {
            "original_task": task.content,
            "plan": task.plan,
            "results": task.results,
        }
        
        # Categorize results by type
        research_results = {k: v for k, v in task.results.items() 
                          if any(st.agent_type == "researcher" for st in task.subtasks if st.id == k)}
        code_results = {k: v for k, v in task.results.items()
                       if any(st.agent_type == "coder" for st in task.subtasks if st.id == k)}
        
        if research_results:
            context["research"] = research_results
        if code_results:
            context["code"] = code_results
        
        message = AgentMessage(
            task_id=f"{task.id}_summary",
            correlation_id=task.id,
            content=f"Summarize the results of: {task.content}",
            context=context
        )
        
        result = await summarizer.execute(message)
        
        if result.status == AgentStatus.COMPLETED:
            task.final_output = result.output
        else:
            # Use raw results as fallback
            task.final_output = {
                "title": "Task Results",
                "executive_summary": "Task completed (summarization failed)",
                "results": task.results,
                "error": result.error
            }
        
        await self._record_event(task.id, "task_summarized", {
            "has_final_output": task.final_output is not None
        })
        
        return task
    
    async def _record_event(self, task_id: str, event_type: str, data: Dict[str, Any]) -> None:
        """Record an event to the state store."""
        event = TaskEvent(
            task_id=task_id,
            event_type=event_type,
            data=data
        )
        await self.state_store.record_event(event)
    
    def get_task(self, task_id: str) -> Optional[Task]:
        """Get a task by ID."""
        return self._tasks.get(task_id)
    
    def get_all_tasks(self) -> List[Task]:
        """Get all tasks."""
        return list(self._tasks.values())
    
    async def cancel_task(self, task_id: str) -> bool:
        """Cancel a task."""
        task = self._tasks.get(task_id)
        if not task:
            return False
        
        if task.status in (TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED):
            return False
        
        task.status = TaskStatus.CANCELLED
        task.completed_at = datetime.utcnow()
        
        await self._record_event(task_id, "task_cancelled", {})
        
        logger.info("Task cancelled", task_id=task_id)
        return True


async def run_orchestrator():
    """
    Main entry point to run the orchestrator.
    
    Sets up Kafka consumers and starts processing.
    """
    manager = TaskManager()
    
    # Consumer for incoming tasks
    consumer = KafkaConsumerClient(
        topics=[Topics.TASKS],
        group_id="orchestrator-manager"
    )
    
    async def handle_task_message(message: Dict[str, Any]) -> None:
        """Handle incoming task messages."""
        value = message.get("value", {})
        event_type = value.get("event_type")
        
        if event_type == "task_requested":
            payload = value.get("payload", {})
            task = await manager.create_task(
                content=payload.get("content", ""),
                context=payload.get("context")
            )
            await manager.execute_task(task)
    
    logger.info("Starting orchestrator...")
    await consumer.consume(handle_task_message)

