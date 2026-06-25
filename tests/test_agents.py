"""Tests for AI Agents."""
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from agents.base_agent import AgentMessage, AgentResult, AgentStatus
from agents.planner_agent import PlannerAgent, TaskPlan
from agents.researcher_agent import ResearcherAgent, ResearchOutput
from agents.coder_agent import CoderAgent, CodeOutput
from agents.summarizer_agent import SummarizerAgent, FinalSummary


class TestAgentMessage:
    """Tests for AgentMessage."""
    
    def test_create_message(self):
        """Test creating an agent message."""
        message = AgentMessage(
            content="Test task",
            context={"key": "value"}
        )
        
        assert message.content == "Test task"
        assert message.context == {"key": "value"}
        assert message.task_id is not None
    
    def test_message_serialization(self):
        """Test message JSON serialization."""
        message = AgentMessage(content="Test")
        json_data = message.model_dump(mode='json')
        
        assert "task_id" in json_data
        assert "content" in json_data
        assert "timestamp" in json_data


class TestAgentResult:
    """Tests for AgentResult."""
    
    def test_create_result(self):
        """Test creating an agent result."""
        result = AgentResult(
            task_id="test-123",
            agent_name="test_agent",
            status=AgentStatus.COMPLETED,
            output={"data": "test"},
            execution_time_ms=100
        )
        
        assert result.task_id == "test-123"
        assert result.status == AgentStatus.COMPLETED
        assert result.execution_time_ms == 100


class TestPlannerAgent:
    """Tests for PlannerAgent."""
    
    def test_agent_initialization(self):
        """Test planner agent initialization."""
        with patch('agents.planner_agent.get_settings') as mock_settings:
            mock_settings.return_value.ollama.planner_model = "llama2"
            mock_settings.return_value.ollama.base_url = "http://localhost:11434"
            mock_settings.return_value.agent.timeout_seconds = 120
            
            agent = PlannerAgent()
            
            assert agent.name == "planner"
            assert "subtask" in agent.description.lower()
    
    def test_fallback_plan(self):
        """Test fallback plan creation."""
        with patch('agents.planner_agent.get_settings') as mock_settings:
            mock_settings.return_value.ollama.planner_model = "llama2"
            mock_settings.return_value.ollama.base_url = "http://localhost:11434"
            mock_settings.return_value.agent.timeout_seconds = 120
            
            agent = PlannerAgent()
            plan = agent._create_fallback_plan("Test task")
            
            assert "subtasks" in plan
            assert len(plan["subtasks"]) == 3
            assert "execution_order" in plan


class TestResearcherAgent:
    """Tests for ResearcherAgent."""
    
    def test_agent_initialization(self):
        """Test researcher agent initialization."""
        with patch('agents.researcher_agent.get_settings') as mock_settings:
            mock_settings.return_value.ollama.researcher_model = "mistral"
            mock_settings.return_value.ollama.base_url = "http://localhost:11434"
            mock_settings.return_value.agent.timeout_seconds = 120
            
            agent = ResearcherAgent()
            
            assert agent.name == "researcher"
    
    def test_fallback_research(self):
        """Test fallback research creation."""
        with patch('agents.researcher_agent.get_settings') as mock_settings:
            mock_settings.return_value.ollama.researcher_model = "mistral"
            mock_settings.return_value.ollama.base_url = "http://localhost:11434"
            mock_settings.return_value.agent.timeout_seconds = 120
            
            agent = ResearcherAgent()
            research = agent._create_fallback_research("query", "raw response")
            
            assert "findings" in research
            assert "overall_summary" in research


class TestCoderAgent:
    """Tests for CoderAgent."""
    
    def test_agent_initialization(self):
        """Test coder agent initialization."""
        with patch('agents.coder_agent.get_settings') as mock_settings:
            mock_settings.return_value.ollama.coder_model = "codellama"
            mock_settings.return_value.ollama.base_url = "http://localhost:11434"
            mock_settings.return_value.agent.timeout_seconds = 120
            
            agent = CoderAgent()
            
            assert agent.name == "coder"
    
    def test_extract_code_from_response(self):
        """Test code extraction from raw response."""
        with patch('agents.coder_agent.get_settings') as mock_settings:
            mock_settings.return_value.ollama.coder_model = "codellama"
            mock_settings.return_value.ollama.base_url = "http://localhost:11434"
            mock_settings.return_value.agent.timeout_seconds = 120
            
            agent = CoderAgent()
            
            response = '''Here's some code:
            
```python
def hello():
    print("Hello, World!")
```

And more:

```javascript
console.log("test");
```
'''
            
            result = agent._extract_code_from_response("task", response)
            
            assert "files" in result
            assert len(result["files"]) == 2


class TestSummarizerAgent:
    """Tests for SummarizerAgent."""
    
    def test_agent_initialization(self):
        """Test summarizer agent initialization."""
        with patch('agents.summarizer_agent.get_settings') as mock_settings:
            mock_settings.return_value.ollama.summarizer_model = "llama2"
            mock_settings.return_value.ollama.base_url = "http://localhost:11434"
            mock_settings.return_value.agent.timeout_seconds = 120
            
            agent = SummarizerAgent()
            
            assert agent.name == "summarizer"
    
    def test_fallback_summary(self):
        """Test fallback summary creation."""
        with patch('agents.summarizer_agent.get_settings') as mock_settings:
            mock_settings.return_value.ollama.summarizer_model = "llama2"
            mock_settings.return_value.ollama.base_url = "http://localhost:11434"
            mock_settings.return_value.agent.timeout_seconds = 120
            
            agent = SummarizerAgent()
            summary = agent._create_fallback_summary("task", "raw response")
            
            assert "title" in summary
            assert "executive_summary" in summary
            assert "sections" in summary

