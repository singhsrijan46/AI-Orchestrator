"""
Researcher Agent - Gathers information and performs analysis.
"""
import json
from typing import Any, Dict, List, Optional
from datetime import datetime
import structlog
from pydantic import BaseModel, Field

from .base_agent import BaseAgent, AgentMessage, AgentResult, AgentStatus
from config import get_settings

logger = structlog.get_logger(__name__)


class ResearchFinding(BaseModel):
    """A single research finding."""
    topic: str
    summary: str
    details: str
    confidence: float = 0.8  # 0-1 confidence score
    sources: List[str] = Field(default_factory=list)
    related_topics: List[str] = Field(default_factory=list)


class ResearchOutput(BaseModel):
    """Complete research output."""
    query: str
    findings: List[ResearchFinding]
    overall_summary: str
    recommendations: List[str]
    limitations: List[str] = Field(default_factory=list)
    follow_up_questions: List[str] = Field(default_factory=list)


class ResearcherAgent(BaseAgent):
    """
    Researcher Agent that gathers and analyzes information.
    
    Responsibilities:
    - Research topics using available knowledge
    - Analyze and synthesize information
    - Provide structured findings
    - Identify gaps and follow-up questions
    
    Note: This version uses LLM knowledge. Can be extended with
    web search tools for live information retrieval.
    """
    
    name = "researcher"
    description = "Gathers and analyzes information on topics"
    
    def __init__(self, **kwargs):
        settings = get_settings()
        model_name = kwargs.pop('model_name', settings.ollama.researcher_model)
        super().__init__(model_name=model_name, temperature=0.5, **kwargs)
    
    def get_system_prompt(self) -> str:
        return """You are an expert research AI assistant. Your role is to:

1. Thoroughly research and analyze the given topic
2. Provide structured, factual findings
3. Cite reasoning and logic clearly
4. Identify limitations in available information
5. Suggest follow-up questions for deeper understanding

You should be:
- Accurate and factual
- Comprehensive but focused
- Clear about confidence levels
- Honest about limitations

IMPORTANT: Respond with valid JSON only. No text before or after.

Response format:
{
    "findings": [
        {
            "topic": "Specific aspect researched",
            "summary": "Brief one-line summary",
            "details": "Detailed explanation and analysis",
            "confidence": 0.8,
            "sources": ["Knowledge area or reasoning"],
            "related_topics": ["Related concept 1", "Related concept 2"]
        }
    ],
    "overall_summary": "Comprehensive summary of all findings",
    "recommendations": ["Actionable recommendation 1", "Recommendation 2"],
    "limitations": ["What couldn't be determined"],
    "follow_up_questions": ["Question for further research"]
}"""

    async def process(self, message: AgentMessage) -> AgentResult:
        """
        Process a research task.
        """
        start_time = datetime.utcnow()
        
        logger.info(
            "Researcher processing task",
            task_id=message.task_id,
            content_preview=message.content[:100]
        )
        
        # Build context from previous results if available
        context_str = ""
        if message.context:
            if "previous_results" in message.context:
                context_str = f"\n\nPrevious research/work:\n{json.dumps(message.context['previous_results'], indent=2)}"
            if "requirements" in message.context:
                context_str += f"\n\nSpecific requirements:\n{message.context['requirements']}"
        
        research_prompt = f"""{self.get_system_prompt()}

RESEARCH TASK:
{message.content}
{context_str}

Provide comprehensive research findings as JSON:"""

        try:
            # Get LLM response
            response = await self.llm.ainvoke(research_prompt)
            
            # Parse JSON response
            try:
                json_str = response.strip()
                if "```json" in json_str:
                    json_str = json_str.split("```json")[1].split("```")[0]
                elif "```" in json_str:
                    json_str = json_str.split("```")[1].split("```")[0]
                
                research_data = json.loads(json_str)
                
            except json.JSONDecodeError:
                logger.warning("Failed to parse JSON, using fallback")
                research_data = self._create_fallback_research(message.content, response)
            
            # Build findings
            findings = []
            for finding in research_data.get("findings", []):
                findings.append(ResearchFinding(
                    topic=finding.get("topic", "Research Topic"),
                    summary=finding.get("summary", ""),
                    details=finding.get("details", ""),
                    confidence=finding.get("confidence", 0.7),
                    sources=finding.get("sources", []),
                    related_topics=finding.get("related_topics", [])
                ))
            
            research_output = ResearchOutput(
                query=message.content,
                findings=findings,
                overall_summary=research_data.get("overall_summary", "Research completed"),
                recommendations=research_data.get("recommendations", []),
                limitations=research_data.get("limitations", []),
                follow_up_questions=research_data.get("follow_up_questions", [])
            )
            
            execution_time = int((datetime.utcnow() - start_time).total_seconds() * 1000)
            
            logger.info(
                "Researcher completed",
                task_id=message.task_id,
                findings_count=len(findings),
                execution_time_ms=execution_time
            )
            
            return AgentResult(
                task_id=message.task_id,
                agent_name=self.name,
                status=AgentStatus.COMPLETED,
                output=research_output.model_dump(),
                execution_time_ms=execution_time,
                metadata={
                    "findings_count": len(findings),
                    "avg_confidence": sum(f.confidence for f in findings) / len(findings) if findings else 0
                }
            )
            
        except Exception as e:
            execution_time = int((datetime.utcnow() - start_time).total_seconds() * 1000)
            
            logger.error(
                "Researcher failed",
                task_id=message.task_id,
                error=str(e),
                exc_info=True
            )
            
            return AgentResult(
                task_id=message.task_id,
                agent_name=self.name,
                status=AgentStatus.FAILED,
                output=None,
                error=str(e),
                execution_time_ms=execution_time
            )
    
    def _create_fallback_research(self, query: str, raw_response: str) -> Dict[str, Any]:
        """Create fallback research output from raw response."""
        return {
            "findings": [
                {
                    "topic": "General Research",
                    "summary": f"Research on: {query[:100]}",
                    "details": raw_response[:2000] if raw_response else "Unable to process research",
                    "confidence": 0.5,
                    "sources": ["LLM knowledge"],
                    "related_topics": []
                }
            ],
            "overall_summary": "Research completed with raw output (JSON parsing failed)",
            "recommendations": ["Review raw output manually"],
            "limitations": ["Structured parsing failed"],
            "follow_up_questions": []
        }

