"""
State Store - Event sourcing and state persistence.
"""
import asyncio
import json
import os
from typing import Any, Dict, List, Optional
from datetime import datetime
from pathlib import Path
import uuid
import structlog
from pydantic import BaseModel, Field
from sqlalchemy import Column, String, Text, DateTime, create_engine, Integer
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker

from config import get_settings

logger = structlog.get_logger(__name__)

Base = declarative_base()


class TaskEvent(BaseModel):
    """An event in the task lifecycle."""
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    task_id: str
    event_type: str
    data: Dict[str, Any] = Field(default_factory=dict)
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }


class TaskEventModel(Base):
    """SQLAlchemy model for task events."""
    __tablename__ = "task_events"
    
    id = Column(String(36), primary_key=True)
    task_id = Column(String(36), index=True, nullable=False)
    event_type = Column(String(50), index=True, nullable=False)
    data = Column(Text, nullable=False)
    timestamp = Column(DateTime, nullable=False)
    sequence = Column(Integer, autoincrement=True)


class TaskStateModel(Base):
    """SQLAlchemy model for current task state."""
    __tablename__ = "task_states"
    
    task_id = Column(String(36), primary_key=True)
    status = Column(String(20), nullable=False)
    content = Column(Text, nullable=False)
    plan = Column(Text, nullable=True)
    results = Column(Text, nullable=True)
    final_output = Column(Text, nullable=True)
    error = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=False)
    updated_at = Column(DateTime, nullable=False)


class StateStore:
    """
    Event-sourced state store for task management.
    
    Features:
    - Event logging for full audit trail
    - State reconstruction from events
    - Persistent storage via SQLite
    - In-memory caching for performance
    """
    
    def __init__(self, db_path: Optional[str] = None):
        settings = get_settings()
        self.db_path = db_path or settings.state_store_path
        
        # Ensure directory exists
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        
        # Initialize database
        self.engine = create_engine(f"sqlite:///{self.db_path}")
        Base.metadata.create_all(self.engine)
        self.Session = sessionmaker(bind=self.engine)
        
        # In-memory event cache (recent events)
        self._event_cache: Dict[str, List[TaskEvent]] = {}
        self._cache_max_events = 100
        
        # Callbacks for event listeners
        self._listeners: List[callable] = []
        
        logger.info("StateStore initialized", db_path=self.db_path)
    
    async def record_event(self, event: TaskEvent) -> None:
        """
        Record an event to the store.
        
        Args:
            event: The event to record
        """
        # Store in database
        session = self.Session()
        try:
            event_model = TaskEventModel(
                id=event.id,
                task_id=event.task_id,
                event_type=event.event_type,
                data=json.dumps(event.data),
                timestamp=event.timestamp
            )
            session.add(event_model)
            session.commit()
        except Exception as e:
            session.rollback()
            logger.error("Failed to record event", error=str(e), event_id=event.id)
            raise
        finally:
            session.close()
        
        # Update cache
        if event.task_id not in self._event_cache:
            self._event_cache[event.task_id] = []
        
        self._event_cache[event.task_id].append(event)
        
        # Trim cache if needed
        if len(self._event_cache[event.task_id]) > self._cache_max_events:
            self._event_cache[event.task_id] = self._event_cache[event.task_id][-self._cache_max_events:]
        
        # Notify listeners
        for listener in self._listeners:
            try:
                await listener(event)
            except Exception as e:
                logger.error("Event listener error", error=str(e))
        
        logger.debug(
            "Event recorded",
            event_id=event.id,
            task_id=event.task_id,
            event_type=event.event_type
        )
    
    async def get_events(
        self,
        task_id: str,
        event_type: Optional[str] = None,
        since: Optional[datetime] = None
    ) -> List[TaskEvent]:
        """
        Get events for a task.
        
        Args:
            task_id: Task identifier
            event_type: Optional filter by event type
            since: Optional filter for events after this time
            
        Returns:
            List of events
        """
        session = self.Session()
        try:
            query = session.query(TaskEventModel).filter(
                TaskEventModel.task_id == task_id
            )
            
            if event_type:
                query = query.filter(TaskEventModel.event_type == event_type)
            
            if since:
                query = query.filter(TaskEventModel.timestamp > since)
            
            query = query.order_by(TaskEventModel.timestamp)
            
            events = []
            for model in query.all():
                events.append(TaskEvent(
                    id=model.id,
                    task_id=model.task_id,
                    event_type=model.event_type,
                    data=json.loads(model.data),
                    timestamp=model.timestamp
                ))
            
            return events
            
        finally:
            session.close()
    
    async def get_latest_event(
        self,
        task_id: str,
        event_type: Optional[str] = None
    ) -> Optional[TaskEvent]:
        """Get the latest event for a task."""
        session = self.Session()
        try:
            query = session.query(TaskEventModel).filter(
                TaskEventModel.task_id == task_id
            )
            
            if event_type:
                query = query.filter(TaskEventModel.event_type == event_type)
            
            model = query.order_by(TaskEventModel.timestamp.desc()).first()
            
            if model:
                return TaskEvent(
                    id=model.id,
                    task_id=model.task_id,
                    event_type=model.event_type,
                    data=json.loads(model.data),
                    timestamp=model.timestamp
                )
            return None
            
        finally:
            session.close()
    
    async def reconstruct_state(self, task_id: str) -> Dict[str, Any]:
        """
        Reconstruct task state from events.
        
        This is the core of event sourcing - rebuilding state
        by replaying all events.
        
        Args:
            task_id: Task identifier
            
        Returns:
            Reconstructed task state
        """
        events = await self.get_events(task_id)
        
        if not events:
            return {}
        
        state = {
            "task_id": task_id,
            "status": "unknown",
            "events": [],
        }
        
        for event in events:
            state["events"].append({
                "type": event.event_type,
                "timestamp": event.timestamp.isoformat(),
            })
            
            # Apply event to state
            if event.event_type == "task_created":
                state["status"] = "created"
                state["content"] = event.data.get("content")
                state["context"] = event.data.get("context")
                state["created_at"] = event.timestamp.isoformat()
                
            elif event.event_type == "task_planned":
                state["status"] = "planned"
                state["plan"] = event.data.get("plan")
                state["subtask_count"] = event.data.get("subtask_count")
                
            elif event.event_type == "subtask_completed":
                if "subtask_results" not in state:
                    state["subtask_results"] = {}
                state["subtask_results"][event.data.get("subtask_id")] = {
                    "agent": event.data.get("agent"),
                    "execution_time_ms": event.data.get("execution_time_ms"),
                }
                
            elif event.event_type == "subtask_failed":
                if "subtask_failures" not in state:
                    state["subtask_failures"] = {}
                state["subtask_failures"][event.data.get("subtask_id")] = {
                    "error": event.data.get("error"),
                }
                
            elif event.event_type == "task_summarized":
                state["status"] = "summarized"
                
            elif event.event_type == "task_completed":
                state["status"] = "completed"
                state["final_output"] = event.data.get("final_output")
                state["completed_at"] = event.timestamp.isoformat()
                
            elif event.event_type == "task_failed":
                state["status"] = "failed"
                state["error"] = event.data.get("error")
                
            elif event.event_type == "task_cancelled":
                state["status"] = "cancelled"
        
        return state
    
    def add_listener(self, callback: callable) -> None:
        """Add an event listener."""
        self._listeners.append(callback)
    
    def remove_listener(self, callback: callable) -> None:
        """Remove an event listener."""
        if callback in self._listeners:
            self._listeners.remove(callback)
    
    async def get_task_timeline(self, task_id: str) -> List[Dict[str, Any]]:
        """
        Get a human-readable timeline of task events.
        
        Args:
            task_id: Task identifier
            
        Returns:
            List of timeline entries
        """
        events = await self.get_events(task_id)
        
        timeline = []
        for event in events:
            entry = {
                "timestamp": event.timestamp.isoformat(),
                "event": event.event_type,
                "description": self._describe_event(event),
            }
            timeline.append(entry)
        
        return timeline
    
    def _describe_event(self, event: TaskEvent) -> str:
        """Generate a human-readable description of an event."""
        descriptions = {
            "task_created": "Task was created",
            "task_planned": f"Task was broken into {event.data.get('subtask_count', '?')} subtasks",
            "subtask_completed": f"Subtask {event.data.get('subtask_id')} completed by {event.data.get('agent')}",
            "subtask_failed": f"Subtask {event.data.get('subtask_id')} failed: {event.data.get('error', 'Unknown error')}",
            "task_summarized": "Results were summarized",
            "task_completed": "Task completed successfully",
            "task_failed": f"Task failed: {event.data.get('error', 'Unknown error')}",
            "task_cancelled": "Task was cancelled",
        }
        
        return descriptions.get(event.event_type, f"Event: {event.event_type}")
    
    async def cleanup_old_events(self, days: int = 30) -> int:
        """
        Clean up events older than specified days.
        
        Args:
            days: Number of days to keep
            
        Returns:
            Number of events deleted
        """
        from datetime import timedelta
        
        cutoff = datetime.utcnow() - timedelta(days=days)
        
        session = self.Session()
        try:
            deleted = session.query(TaskEventModel).filter(
                TaskEventModel.timestamp < cutoff
            ).delete()
            session.commit()
            
            logger.info("Cleaned up old events", deleted_count=deleted, cutoff_days=days)
            return deleted
            
        except Exception as e:
            session.rollback()
            logger.error("Failed to cleanup events", error=str(e))
            raise
        finally:
            session.close()

