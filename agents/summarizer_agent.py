"""
Summarizer Agent - Synthesizes results into final outputs.
"""
import json
from typing import Any, Dict, List, Optional
from datetime import datetime
import structlog
from pydantic import BaseModel, Field

from .base_agent import BaseAgent, AgentMessage, AgentResult, AgentStatus
from config import get_settings

logger = structlog.get_logger(__name__)


class SummarySection(BaseModel):
    """A section of the summary."""
    title: str
    content: str
    highlights: List[str] = Field(default_factory=list)


class FinalSummary(BaseModel):
    """Complete summarized output."""
    title: str
    executive_summary: str
    sections: List[SummarySection]
    key_takeaways: List[str]
    deliverables: List[Dict[str, Any]] = Field(default_factory=list)
    next_steps: List[str] = Field(default_factory=list)
    appendix: Dict[str, Any] = Field(default_factory=dict)


class SummarizerAgent(BaseAgent):
    """
    Summarizer Agent that synthesizes results into polished outputs.
    
    Responsibilities:
    - Combine results from multiple agents
    - Create coherent, structured summaries
    - Highlight key findings and deliverables
    - Suggest next steps
    """
    
    name = "summarizer"
    description = "Synthesizes results into polished final outputs"
    
    def __init__(self, **kwargs):
        settings = get_settings()
        model_name = kwargs.pop('model_name', settings.ollama.summarizer_model)
        super().__init__(model_name=model_name, temperature=0.4, **kwargs)
    
    def get_system_prompt(self) -> str:
        return """You are an expert at synthesizing information into clear, actionable summaries. Your role is to:

1. Combine results from multiple sources into a coherent narrative
2. Create executive summaries for quick understanding
3. Highlight key findings and deliverables
4. Organize information logically
5. Suggest concrete next steps

Writing style:
- Clear and concise
- Professional but accessible
- Action-oriented
- Well-structured with headers

IMPORTANT: Respond with valid JSON only.

Response format:
{
    "title": "Project/Task Title",
    "executive_summary": "2-3 sentence overview of everything accomplished",
    "sections": [
        {
            "title": "Section Title",
            "content": "Detailed content for this section",
            "highlights": ["Key point 1", "Key point 2"]
        }
    ],
    "key_takeaways": ["Main takeaway 1", "Main takeaway 2"],
    "deliverables": [
        {"name": "Deliverable name", "type": "code|document|analysis", "description": "What it is"}
    ],
    "next_steps": ["Recommended next action 1", "Next action 2"],
    "appendix": {
        "references": [],
        "additional_notes": ""
    }
}"""

    async def process(self, message: AgentMessage) -> AgentResult:
        """
        Process and summarize all gathered results.
        """
        start_time = datetime.utcnow()
        
        logger.info(
            "Summarizer processing task",
            task_id=message.task_id,
            context_keys=list(message.context.keys()) if message.context else []
        )
        
        # Build comprehensive context from all previous results
        context_parts = []
        
        if message.context:
            # Original task
            if "original_task" in message.context:
                context_parts.append(f"ORIGINAL TASK:\n{message.context['original_task']}")
            
            # Plan
            if "plan" in message.context:
                context_parts.append(f"EXECUTION PLAN:\n{json.dumps(message.context['plan'], indent=2)}")
            
            # Research findings
            if "research" in message.context:
                context_parts.append(f"RESEARCH FINDINGS:\n{json.dumps(message.context['research'], indent=2)}")
            
            # Code outputs
            if "code" in message.context:
                context_parts.append(f"CODE DELIVERABLES:\n{json.dumps(message.context['code'], indent=2)}")
            
            # Any other results
            if "results" in message.context:
                context_parts.append(f"ADDITIONAL RESULTS:\n{json.dumps(message.context['results'], indent=2)}")
        
        context_str = "\n\n---\n\n".join(context_parts) if context_parts else message.content
        
        summarize_prompt = f"""{self.get_system_prompt()}

TASK TO SUMMARIZE:
{message.content}

ALL GATHERED INFORMATION:
{context_str}

Create a comprehensive summary as JSON:"""

        try:
            # Get LLM response
            response = await self.llm.ainvoke(summarize_prompt)
            
            # Parse JSON response
            try:
                json_str = response.strip()
                if "```json" in json_str:
                    json_str = json_str.split("```json")[1].split("```")[0]
                elif "```" in json_str:
                    json_str = json_str.split("```")[1].split("```")[0]
                
                summary_data = json.loads(json_str)
                
            except json.JSONDecodeError:
                logger.warning("Failed to parse JSON, creating fallback summary")
                summary_data = self._create_fallback_summary(message.content, response)
            
            # Build sections
            sections = []
            for section in summary_data.get("sections", []):
                sections.append(SummarySection(
                    title=section.get("title", "Section"),
                    content=section.get("content", ""),
                    highlights=section.get("highlights", [])
                ))
            
            final_summary = FinalSummary(
                title=summary_data.get("title", "Task Summary"),
                executive_summary=summary_data.get("executive_summary", "Summary completed"),
                sections=sections,
                key_takeaways=summary_data.get("key_takeaways", []),
                deliverables=summary_data.get("deliverables", []),
                next_steps=summary_data.get("next_steps", []),
                appendix=summary_data.get("appendix", {})
            )
            
            execution_time = int((datetime.utcnow() - start_time).total_seconds() * 1000)
            
            logger.info(
                "Summarizer completed",
                task_id=message.task_id,
                sections_count=len(sections),
                execution_time_ms=execution_time
            )
            
            return AgentResult(
                task_id=message.task_id,
                agent_name=self.name,
                status=AgentStatus.COMPLETED,
                output=final_summary.model_dump(),
                execution_time_ms=execution_time,
                metadata={
                    "sections_count": len(sections),
                    "deliverables_count": len(final_summary.deliverables),
                    "next_steps_count": len(final_summary.next_steps)
                }
            )
            
        except Exception as e:
            execution_time = int((datetime.utcnow() - start_time).total_seconds() * 1000)
            
            logger.error(
                "Summarizer failed",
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
    
    def _create_fallback_summary(self, task: str, raw_response: str) -> Dict[str, Any]:
        """Create fallback summary from raw response."""
        return {
            "title": "Task Summary",
            "executive_summary": f"Task completed: {task[:100]}",
            "sections": [
                {
                    "title": "Summary",
                    "content": raw_response[:2000] if raw_response else "Summary generation completed",
                    "highlights": []
                }
            ],
            "key_takeaways": ["Review the detailed summary above"],
            "deliverables": [],
            "next_steps": ["Review generated output", "Verify results manually"],
            "appendix": {
                "note": "JSON parsing failed, raw output included"
            }
        }

