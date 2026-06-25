"""Tests for the Orchestrator components."""
import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from datetime import datetime

from orchestrator.router import AgentRouter, LoadBalancer
from orchestrator.state_store import TaskEvent, StateStore


class TestAgentRouter:
    """Tests for AgentRouter."""
    
    def test_router_initialization(self):
        """Test router initialization."""
        router = AgentRouter()
        assert router is not None
    
    def test_get_topic_for_agent(self):
        """Test getting topic for agent type."""
        router = AgentRouter()
        
        assert "planner" in router.get_topic_for_agent("planner")
        assert "research" in router.get_topic_for_agent("researcher")
        assert "code" in router.get_topic_for_agent("coder")
    
    def test_suggest_agent_for_research(self):
        """Test agent suggestion for research tasks."""
        router = AgentRouter()
        
        agent, confidence = router.suggest_agent(
            "Research the best practices for Python development"
        )
        
        assert agent == "researcher"
        assert confidence > 0
    
    def test_suggest_agent_for_coding(self):
        """Test agent suggestion for coding tasks."""
        router = AgentRouter()
        
        agent, confidence = router.suggest_agent(
            "Write a Python function to calculate fibonacci"
        )
        
        assert agent == "coder"
        assert confidence > 0
    
    def test_suggest_agent_for_summary(self):
        """Test agent suggestion for summary tasks."""
        router = AgentRouter()
        
        agent, confidence = router.suggest_agent(
            "Summarize the final report and create an overview"
        )
        
        assert agent == "summarizer"
        assert confidence > 0
    
    def test_analyze_task(self):
        """Test task analysis."""
        router = AgentRouter()
        
        analysis = router.analyze_task(
            "Research and then implement a complete authentication system"
        )
        
        assert "suggested_agent" in analysis
        assert "confidence" in analysis
        assert "needs_planning" in analysis
        assert analysis["needs_planning"] == True  # Complex task
    
    def test_execution_route(self):
        """Test execution route ordering."""
        router = AgentRouter()
        
        route = router.get_execution_route(
            ["summarizer", "researcher", "coder"]
        )
        
        # Should be ordered: researcher -> coder -> summarizer
        assert route.index("researcher") < route.index("coder")
        assert route.index("coder") < route.index("summarizer")


class TestLoadBalancer:
    """Tests for LoadBalancer."""
    
    def test_register_instance(self):
        """Test registering agent instances."""
        lb = LoadBalancer()
        
        lb.register_instance("researcher", "instance-1")
        lb.register_instance("researcher", "instance-2")
        
        stats = lb.get_stats()
        assert stats["agents"]["researcher"]["instance_count"] == 2
    
    def test_get_instance_round_robin(self):
        """Test round-robin instance selection."""
        lb = LoadBalancer()
        
        lb.register_instance("coder", "coder-1")
        lb.register_instance("coder", "coder-2")
        
        first = lb.get_instance("coder")
        second = lb.get_instance("coder")
        third = lb.get_instance("coder")
        
        assert first == "coder-1"
        assert second == "coder-2"
        assert third == "coder-1"  # Round-robin back to first
    
    def test_deregister_instance(self):
        """Test deregistering instances."""
        lb = LoadBalancer()
        
        lb.register_instance("planner", "planner-1")
        lb.deregister_instance("planner", "planner-1")
        
        assert lb.get_instance("planner") is None


class TestTaskEvent:
    """Tests for TaskEvent."""
    
    def test_create_event(self):
        """Test creating a task event."""
        event = TaskEvent(
            task_id="task-123",
            event_type="task_created",
            data={"content": "Test task"}
        )
        
        assert event.task_id == "task-123"
        assert event.event_type == "task_created"
        assert event.id is not None
        assert event.timestamp is not None
    
    def test_event_serialization(self):
        """Test event JSON serialization."""
        event = TaskEvent(
            task_id="task-123",
            event_type="task_completed",
            data={"output": "success"}
        )
        
        json_data = event.model_dump(mode='json')
        
        assert json_data["task_id"] == "task-123"
        assert "timestamp" in json_data


class TestStateStore:
    """Tests for StateStore."""
    
    @pytest.fixture
    def temp_store(self, tmp_path):
        """Create a temporary state store."""
        db_path = tmp_path / "test_state.db"
        with patch('orchestrator.state_store.get_settings') as mock_settings:
            mock_settings.return_value.state_store_path = str(db_path)
            store = StateStore(str(db_path))
        return store
    
    @pytest.mark.asyncio
    async def test_record_and_get_events(self, temp_store):
        """Test recording and retrieving events."""
        event = TaskEvent(
            task_id="test-task",
            event_type="task_created",
            data={"content": "Test"}
        )
        
        await temp_store.record_event(event)
        
        events = await temp_store.get_events("test-task")
        
        assert len(events) == 1
        assert events[0].event_type == "task_created"
    
    @pytest.mark.asyncio
    async def test_reconstruct_state(self, temp_store):
        """Test state reconstruction from events."""
        # Record multiple events
        await temp_store.record_event(TaskEvent(
            task_id="task-123",
            event_type="task_created",
            data={"content": "Build an API"}
        ))
        
        await temp_store.record_event(TaskEvent(
            task_id="task-123",
            event_type="task_planned",
            data={"plan": {}, "subtask_count": 3}
        ))
        
        await temp_store.record_event(TaskEvent(
            task_id="task-123",
            event_type="task_completed",
            data={"final_output": {"summary": "Done"}}
        ))
        
        # Reconstruct
        state = await temp_store.reconstruct_state("task-123")
        
        assert state["status"] == "completed"
        assert state["content"] == "Build an API"
        assert len(state["events"]) == 3
    
    @pytest.mark.asyncio
    async def test_get_latest_event(self, temp_store):
        """Test getting latest event."""
        await temp_store.record_event(TaskEvent(
            task_id="task-1",
            event_type="event_a",
            data={}
        ))
        
        await temp_store.record_event(TaskEvent(
            task_id="task-1",
            event_type="event_b",
            data={}
        ))
        
        latest = await temp_store.get_latest_event("task-1")
        
        assert latest.event_type == "event_b"
    
    @pytest.mark.asyncio
    async def test_task_timeline(self, temp_store):
        """Test getting task timeline."""
        await temp_store.record_event(TaskEvent(
            task_id="task-timeline",
            event_type="task_created",
            data={}
        ))
        
        await temp_store.record_event(TaskEvent(
            task_id="task-timeline",
            event_type="task_completed",
            data={}
        ))
        
        timeline = await temp_store.get_task_timeline("task-timeline")
        
        assert len(timeline) == 2
        assert "description" in timeline[0]

