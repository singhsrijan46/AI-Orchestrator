"""
Agent Router - Routes tasks to appropriate agents and topics.
"""

from typing import Dict, List, Optional, Tuple

import structlog

from config import Topics

logger = structlog.get_logger(__name__)


class AgentRouter:
    """
    Routes tasks to appropriate agents and Kafka topics.

    Responsibilities:
    - Map agent types to Kafka topics
    - Determine agent selection based on task content
    - Manage routing rules and priorities
    """

    # Agent type to topic mapping
    AGENT_TOPICS: Dict[str, str] = {
        "planner": Topics.PLANNER,
        "researcher": Topics.RESEARCH,
        "coder": Topics.CODE,
        "summarizer": Topics.SUMMARIZE,
    }

    # Keywords that suggest specific agent types
    AGENT_KEYWORDS: Dict[str, List[str]] = {
        "researcher": [
            "research",
            "find",
            "search",
            "gather",
            "analyze",
            "investigate",
            "learn",
            "understand",
            "explain",
            "what is",
            "how does",
            "compare",
            "evaluate",
            "study",
            "information",
        ],
        "coder": [
            "code",
            "write",
            "implement",
            "build",
            "create",
            "develop",
            "program",
            "script",
            "function",
            "class",
            "api",
            "backend",
            "frontend",
            "database",
            "fix",
            "debug",
            "refactor",
            "test",
        ],
        "summarizer": [
            "summarize",
            "summary",
            "conclude",
            "report",
            "final",
            "combine",
            "synthesize",
            "overview",
            "document",
        ],
    }

    def __init__(self):
        logger.debug("AgentRouter initialized")

    def get_topic_for_agent(self, agent_type: str) -> str:
        """
        Get the Kafka topic for an agent type.

        Args:
            agent_type: Type of agent (planner, researcher, coder, summarizer)

        Returns:
            Kafka topic name
        """
        return self.AGENT_TOPICS.get(agent_type, Topics.TASKS)

    def suggest_agent(self, content: str) -> Tuple[str, float]:
        """
        Suggest the best agent for a task based on content analysis.

        Args:
            content: Task content/description

        Returns:
            Tuple of (agent_type, confidence_score)
        """
        content_lower = content.lower()
        scores: Dict[str, int] = {
            "researcher": 0,
            "coder": 0,
            "summarizer": 0,
        }

        # Score based on keyword matches
        for agent_type, keywords in self.AGENT_KEYWORDS.items():
            for keyword in keywords:
                if keyword in content_lower:
                    scores[agent_type] += 1

        # Find highest scoring agent
        max_agent = max(scores, key=scores.get)
        max_score = scores[max_agent]
        total_keywords = sum(len(kw) for kw in self.AGENT_KEYWORDS.values())

        # Calculate confidence
        if max_score == 0:
            # Default to researcher for unknown tasks
            return ("researcher", 0.3)

        confidence = min(max_score / 5.0, 1.0)  # Cap at 1.0

        return (max_agent, confidence)

    def analyze_task(self, content: str) -> Dict[str, any]:
        """
        Analyze a task and provide routing recommendations.

        Args:
            content: Task content

        Returns:
            Analysis including suggested agents and routing
        """
        suggested_agent, confidence = self.suggest_agent(content)

        # Check if task is complex (might need planning)
        complexity_indicators = [
            "and then",
            "also",
            "multiple",
            "several",
            "all",
            "complete",
            "full",
            "comprehensive",
            "end-to-end",
        ]
        is_complex = any(ind in content.lower() for ind in complexity_indicators)

        return {
            "suggested_agent": suggested_agent,
            "confidence": confidence,
            "needs_planning": is_complex or len(content) > 200,
            "topic": self.get_topic_for_agent(suggested_agent),
            "complexity": "high" if is_complex else "low",
        }

    def get_execution_route(
        self, agent_types: List[str], dependencies: Optional[Dict[str, List[str]]] = None
    ) -> List[str]:
        """
        Get the execution order for a list of agent types.

        Args:
            agent_types: List of agent types to execute
            dependencies: Optional dependency mapping

        Returns:
            Ordered list of agent types
        """
        if not dependencies:
            # Default order: research -> code -> summarize
            priority = {
                "researcher": 0,
                "coder": 1,
                "summarizer": 2,
            }
            return sorted(agent_types, key=lambda x: priority.get(x, 99))

        # Topological sort based on dependencies
        result = []
        remaining = set(agent_types)
        completed = set()

        while remaining:
            # Find agents with no pending dependencies
            ready = []
            for agent in remaining:
                deps = dependencies.get(agent, [])
                if all(d in completed for d in deps):
                    ready.append(agent)

            if not ready:
                # Circular dependency or error - just add remaining
                result.extend(remaining)
                break

            # Add ready agents
            for agent in ready:
                result.append(agent)
                completed.add(agent)
                remaining.remove(agent)

        return result


class LoadBalancer:
    """
    Load balancer for distributing work across agent instances.

    Tracks agent health and distributes work evenly.
    """

    def __init__(self):
        # Agent instance tracking
        self._instances: Dict[str, List[str]] = {}  # agent_type -> instance_ids
        self._instance_load: Dict[str, int] = {}  # instance_id -> current_load
        self._round_robin_idx: Dict[str, int] = {}  # agent_type -> current_index

    def register_instance(self, agent_type: str, instance_id: str) -> None:
        """Register an agent instance."""
        if agent_type not in self._instances:
            self._instances[agent_type] = []
            self._round_robin_idx[agent_type] = 0

        if instance_id not in self._instances[agent_type]:
            self._instances[agent_type].append(instance_id)
            self._instance_load[instance_id] = 0
            logger.info("Agent instance registered", agent_type=agent_type, instance_id=instance_id)

    def deregister_instance(self, agent_type: str, instance_id: str) -> None:
        """Deregister an agent instance."""
        if agent_type in self._instances and instance_id in self._instances[agent_type]:
            self._instances[agent_type].remove(instance_id)
            del self._instance_load[instance_id]
            logger.info(
                "Agent instance deregistered", agent_type=agent_type, instance_id=instance_id
            )

    def get_instance(self, agent_type: str) -> Optional[str]:
        """
        Get the next instance for an agent type using round-robin.

        Returns:
            Instance ID or None if no instances available
        """
        instances = self._instances.get(agent_type, [])
        if not instances:
            return None

        idx = self._round_robin_idx.get(agent_type, 0)
        instance_id = instances[idx % len(instances)]
        self._round_robin_idx[agent_type] = idx + 1

        return instance_id

    def get_least_loaded_instance(self, agent_type: str) -> Optional[str]:
        """
        Get the least loaded instance for an agent type.

        Returns:
            Instance ID or None if no instances available
        """
        instances = self._instances.get(agent_type, [])
        if not instances:
            return None

        return min(instances, key=lambda x: self._instance_load.get(x, 0))

    def report_load(self, instance_id: str, load: int) -> None:
        """Update load for an instance."""
        self._instance_load[instance_id] = load

    def get_stats(self) -> Dict[str, any]:
        """Get load balancer statistics."""
        return {
            "agents": {
                agent_type: {
                    "instance_count": len(instances),
                    "instances": [
                        {"id": inst, "load": self._instance_load.get(inst, 0)} for inst in instances
                    ],
                }
                for agent_type, instances in self._instances.items()
            }
        }
