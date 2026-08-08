"""
FastAPI Web Application for the AI Orchestrator.
"""

import asyncio
import json
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

import structlog
from fastapi import BackgroundTasks, FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from sse_starlette.sse import EventSourceResponse

from config import get_settings
from orchestrator import Task, TaskManager, TaskStatus
from orchestrator.state_store import StateStore

logger = structlog.get_logger(__name__)

# FastAPI app
app = FastAPI(
    title="🚀 AI Orchestrator",
    description="Distributed AI Agent Orchestration System",
    version="1.0.0",
)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Global state
task_manager: Optional[TaskManager] = None
active_connections: Set[WebSocket] = set()
task_updates: Dict[str, List[Dict]] = {}


# Pydantic models for API
class TaskRequest(BaseModel):
    """Request to create a new task."""

    content: str = Field(..., min_length=1, description="Task description")
    context: Dict[str, Any] = Field(default_factory=dict, description="Additional context")


class TaskResponse(BaseModel):
    """Response containing task details."""

    id: str
    content: str
    status: str
    created_at: str
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    subtasks: List[Dict] = []
    final_output: Optional[Dict] = None
    error: Optional[str] = None


class SystemStatus(BaseModel):
    """System status response."""

    kafka: Dict[str, Any]
    ollama: Dict[str, Any]
    state_store: Dict[str, Any]
    active_tasks: int


# WebSocket connection manager
class ConnectionManager:
    """Manage WebSocket connections."""

    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        logger.info("WebSocket connected", total=len(self.active_connections))

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
        logger.info("WebSocket disconnected", total=len(self.active_connections))

    async def broadcast(self, message: Dict):
        """Broadcast message to all connected clients."""
        disconnected = []
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                disconnected.append(connection)

        for conn in disconnected:
            self.disconnect(conn)

    async def send_to_task(self, task_id: str, message: Dict):
        """Send update for a specific task."""
        message["task_id"] = task_id
        await self.broadcast(message)


manager = ConnectionManager()


@app.on_event("startup")
async def startup_event():
    """Initialize on startup."""
    global task_manager
    task_manager = TaskManager()

    # Set up callbacks for real-time updates
    async def on_task_complete(task: Task):
        await manager.broadcast(
            {
                "type": "task_completed",
                "task_id": task.id,
                "status": task.status.value,
                "final_output": task.final_output,
            }
        )

    async def on_task_failed(task: Task, error: str):
        await manager.broadcast(
            {
                "type": "task_failed",
                "task_id": task.id,
                "error": error,
            }
        )

    task_manager.set_completion_callback(on_task_complete)
    task_manager.set_failure_callback(on_task_failed)

    logger.info("Web UI started")


@app.get("/", response_class=HTMLResponse)
async def index():
    """Serve the main UI."""
    return get_html_template()


@app.get("/api/status", response_model=SystemStatus)
async def get_status():
    """Get system status."""
    settings = get_settings()
    status = {
        "kafka": {"status": "unknown"},
        "llm": {"status": "unknown", "provider": settings.llm.default_provider},
        "state_store": {"status": "unknown"},
        "active_tasks": 0,
    }

    # Check Kafka
    try:
        from kafka.topics import TopicManager

        tm = TopicManager()
        topics = tm.list_topics()
        status["kafka"] = {"status": "connected", "topics": len(topics)}
    except Exception as e:
        status["kafka"] = {"status": "disconnected", "error": str(e)[:100]}

    # Check LLM Provider
    try:
        provider = settings.llm.default_provider
        if provider == "ollama":
            import httpx
            async with httpx.AsyncClient() as client:
                response = await client.get(f"{settings.llm.base_url}/api/tags", timeout=5)
                if response.status_code == 200:
                    models = response.json().get("models", [])
                    status["llm"].update({"status": "running", "models": [m["name"] for m in models]})
        else:
            status["llm"].update({"status": "running", "models": [f"{provider} api"]})
    except Exception as e:
        status["llm"].update({"status": "not_running", "error": str(e)[:100]})

    # Check State Store
    try:
        db_path = Path(settings.state_store_path)
        if db_path.exists():
            status["state_store"] = {"status": "available", "size_bytes": db_path.stat().st_size}
        else:
            status["state_store"] = {"status": "not_created"}
    except Exception as e:
        status["state_store"] = {"status": "error", "error": str(e)[:100]}

    # Active tasks
    if task_manager:
        status["active_tasks"] = len(
            [
                t
                for t in task_manager.get_all_tasks()
                if t.status not in (TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED)
            ]
        )

    return status


@app.get("/api/tasks")
async def list_tasks():
    """List all tasks."""
    if not task_manager:
        return []

    tasks = task_manager.get_all_tasks()
    return [
        {
            "id": t.id,
            "content": t.content[:100] + "..." if len(t.content) > 100 else t.content,
            "status": t.status.value,
            "created_at": t.created_at.isoformat(),
            "subtask_count": len(t.subtasks),
        }
        for t in sorted(tasks, key=lambda x: x.created_at, reverse=True)
    ]


@app.get("/api/tasks/{task_id}")
async def get_task(task_id: str):
    """Get task details."""
    if not task_manager:
        raise HTTPException(status_code=503, detail="Service not ready")

    task = task_manager.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    return {
        "id": task.id,
        "content": task.content,
        "status": task.status.value,
        "created_at": task.created_at.isoformat(),
        "started_at": task.started_at.isoformat() if task.started_at else None,
        "completed_at": task.completed_at.isoformat() if task.completed_at else None,
        "plan": task.plan,
        "subtasks": [st.model_dump() for st in task.subtasks],
        "results": task.results,
        "final_output": task.final_output,
        "error": task.error,
    }


@app.post("/api/tasks")
async def create_task(request: TaskRequest, background_tasks: BackgroundTasks):
    """Create and execute a new task."""
    if not task_manager:
        raise HTTPException(status_code=503, detail="Service not ready")

    # Create task
    task = await task_manager.create_task(request.content, request.context)

    # Notify clients
    await manager.broadcast(
        {
            "type": "task_created",
            "task_id": task.id,
            "content": task.content,
            "status": task.status.value,
        }
    )

    # Execute in background
    async def execute_with_updates():
        try:
            # Send planning update
            await manager.broadcast(
                {
                    "type": "task_update",
                    "task_id": task.id,
                    "phase": "planning",
                    "message": "Breaking down task into subtasks...",
                }
            )

            await task_manager.execute_task(task)

        except Exception as e:
            await manager.broadcast(
                {
                    "type": "task_failed",
                    "task_id": task.id,
                    "error": str(e),
                }
            )

    background_tasks.add_task(execute_with_updates)

    return {
        "id": task.id,
        "status": task.status.value,
        "message": "Task created and execution started",
    }


@app.delete("/api/tasks/{task_id}")
async def cancel_task(task_id: str):
    """Cancel a task."""
    if not task_manager:
        raise HTTPException(status_code=503, detail="Service not ready")

    success = await task_manager.cancel_task(task_id)
    if not success:
        raise HTTPException(status_code=400, detail="Cannot cancel task")

    await manager.broadcast(
        {
            "type": "task_cancelled",
            "task_id": task_id,
        }
    )

    return {"status": "cancelled"}


@app.get("/api/tasks/{task_id}/timeline")
async def get_task_timeline(task_id: str):
    """Get task event timeline."""
    if not task_manager:
        raise HTTPException(status_code=503, detail="Service not ready")

    timeline = await task_manager.state_store.get_task_timeline(task_id)
    return timeline


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint for real-time updates."""
    await manager.connect(websocket)

    try:
        while True:
            # Keep connection alive and handle incoming messages
            data = await websocket.receive_text()

            try:
                message = json.loads(data)

                # Handle ping
                if message.get("type") == "ping":
                    await websocket.send_json({"type": "pong"})

                # Handle task subscription
                elif message.get("type") == "subscribe":
                    task_id = message.get("task_id")
                    if task_id and task_manager:
                        task = task_manager.get_task(task_id)
                        if task:
                            await websocket.send_json(
                                {
                                    "type": "task_state",
                                    "task_id": task_id,
                                    "status": task.status.value,
                                    "subtasks": [st.model_dump() for st in task.subtasks],
                                }
                            )

            except json.JSONDecodeError:
                pass

    except WebSocketDisconnect:
        manager.disconnect(websocket)


@app.get("/api/agents")
async def list_agents():
    """List available agents."""
    settings = get_settings()
    return [
        {
            "name": "Planner",
            "type": "planner",
            "model": settings.llm.planner_model,
            "description": "Breaks complex tasks into manageable subtasks",
            "icon": "🎯",
        },
        {
            "name": "Researcher",
            "type": "researcher",
            "model": settings.llm.researcher_model,
            "description": "Gathers and analyzes information",
            "icon": "🔍",
        },
        {
            "name": "Coder",
            "type": "coder",
            "model": settings.llm.coder_model,
            "description": "Writes and refactors production-quality code",
            "icon": "💻",
        },
        {
            "name": "Summarizer",
            "type": "summarizer",
            "model": settings.llm.summarizer_model,
            "description": "Synthesizes results into polished outputs",
            "icon": "📝",
        },
    ]


def get_html_template() -> str:
    """Return the main HTML template."""
    return """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>🚀 AI Orchestrator</title>
    <link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;600;700&family=Space+Grotesk:wght@400;500;600;700&display=swap" rel="stylesheet">
    <style>
        :root {
            --bg-primary: #0a0a0f;
            --bg-secondary: #12121a;
            --bg-tertiary: #1a1a25;
            --bg-card: #15151f;
            --text-primary: #e4e4eb;
            --text-secondary: #9494a8;
            --text-muted: #5c5c70;
            --accent-cyan: #00d4ff;
            --accent-purple: #a855f7;
            --accent-green: #22c55e;
            --accent-orange: #f97316;
            --accent-red: #ef4444;
            --accent-yellow: #eab308;
            --border-color: #2a2a3a;
            --glow-cyan: 0 0 20px rgba(0, 212, 255, 0.3);
            --glow-purple: 0 0 20px rgba(168, 85, 247, 0.3);
        }
        
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }
        
        body {
            font-family: 'Space Grotesk', sans-serif;
            background: var(--bg-primary);
            color: var(--text-primary);
            min-height: 100vh;
            overflow-x: hidden;
        }
        
        /* Animated background */
        .bg-pattern {
            position: fixed;
            top: 0;
            left: 0;
            right: 0;
            bottom: 0;
            background: 
                radial-gradient(circle at 20% 80%, rgba(168, 85, 247, 0.08) 0%, transparent 50%),
                radial-gradient(circle at 80% 20%, rgba(0, 212, 255, 0.08) 0%, transparent 50%),
                radial-gradient(circle at 50% 50%, rgba(34, 197, 94, 0.03) 0%, transparent 70%);
            pointer-events: none;
            z-index: 0;
        }
        
        .container {
            max-width: 1400px;
            margin: 0 auto;
            padding: 2rem;
            position: relative;
            z-index: 1;
        }
        
        /* Header */
        header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 2rem;
            padding-bottom: 1.5rem;
            border-bottom: 1px solid var(--border-color);
        }
        
        .logo {
            display: flex;
            align-items: center;
            gap: 1rem;
        }
        
        .logo h1 {
            font-size: 1.75rem;
            font-weight: 700;
            background: linear-gradient(135deg, var(--accent-cyan), var(--accent-purple));
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
            background-clip: text;
        }
        
        .status-indicators {
            display: flex;
            gap: 1rem;
        }
        
        .status-dot {
            display: flex;
            align-items: center;
            gap: 0.5rem;
            padding: 0.5rem 1rem;
            background: var(--bg-secondary);
            border-radius: 2rem;
            font-size: 0.85rem;
            color: var(--text-secondary);
        }
        
        .status-dot::before {
            content: '';
            width: 8px;
            height: 8px;
            border-radius: 50%;
            background: var(--accent-green);
            animation: pulse 2s infinite;
        }
        
        .status-dot.offline::before {
            background: var(--accent-red);
            animation: none;
        }
        
        @keyframes pulse {
            0%, 100% { opacity: 1; }
            50% { opacity: 0.5; }
        }
        
        /* Main Grid */
        .main-grid {
            display: grid;
            grid-template-columns: 1fr 400px;
            gap: 2rem;
        }
        
        @media (max-width: 1200px) {
            .main-grid {
                grid-template-columns: 1fr;
            }
        }
        
        /* Task Input */
        .task-input-section {
            background: var(--bg-card);
            border: 1px solid var(--border-color);
            border-radius: 1rem;
            padding: 1.5rem;
            margin-bottom: 2rem;
        }
        
        .task-input-section h2 {
            font-size: 1.1rem;
            color: var(--text-secondary);
            margin-bottom: 1rem;
            display: flex;
            align-items: center;
            gap: 0.5rem;
        }
        
        .input-wrapper {
            display: flex;
            gap: 1rem;
        }
        
        .task-input {
            flex: 1;
            background: var(--bg-secondary);
            border: 2px solid var(--border-color);
            border-radius: 0.75rem;
            padding: 1rem 1.25rem;
            font-size: 1rem;
            color: var(--text-primary);
            font-family: inherit;
            transition: all 0.3s ease;
            resize: none;
            min-height: 60px;
        }
        
        .task-input:focus {
            outline: none;
            border-color: var(--accent-cyan);
            box-shadow: var(--glow-cyan);
        }
        
        .task-input::placeholder {
            color: var(--text-muted);
        }
        
        .submit-btn {
            background: linear-gradient(135deg, var(--accent-cyan), var(--accent-purple));
            border: none;
            border-radius: 0.75rem;
            padding: 1rem 2rem;
            font-size: 1rem;
            font-weight: 600;
            color: white;
            cursor: pointer;
            transition: all 0.3s ease;
            display: flex;
            align-items: center;
            gap: 0.5rem;
            white-space: nowrap;
        }
        
        .submit-btn:hover {
            transform: translateY(-2px);
            box-shadow: var(--glow-purple);
        }
        
        .submit-btn:disabled {
            opacity: 0.5;
            cursor: not-allowed;
            transform: none;
        }
        
        /* Task List */
        .task-list-section {
            background: var(--bg-card);
            border: 1px solid var(--border-color);
            border-radius: 1rem;
            overflow: hidden;
        }
        
        .section-header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            padding: 1.25rem 1.5rem;
            border-bottom: 1px solid var(--border-color);
        }
        
        .section-header h2 {
            font-size: 1.1rem;
            display: flex;
            align-items: center;
            gap: 0.5rem;
        }
        
        .task-count {
            background: var(--bg-secondary);
            padding: 0.25rem 0.75rem;
            border-radius: 1rem;
            font-size: 0.85rem;
            color: var(--text-secondary);
        }
        
        .task-list {
            max-height: 500px;
            overflow-y: auto;
        }
        
        .task-item {
            padding: 1.25rem 1.5rem;
            border-bottom: 1px solid var(--border-color);
            cursor: pointer;
            transition: all 0.2s ease;
        }
        
        .task-item:hover {
            background: var(--bg-secondary);
        }
        
        .task-item.active {
            background: var(--bg-tertiary);
            border-left: 3px solid var(--accent-cyan);
        }
        
        .task-item-header {
            display: flex;
            justify-content: space-between;
            align-items: flex-start;
            margin-bottom: 0.5rem;
        }
        
        .task-content {
            font-size: 0.95rem;
            color: var(--text-primary);
            line-height: 1.4;
            max-width: 80%;
        }
        
        .task-status {
            padding: 0.25rem 0.75rem;
            border-radius: 1rem;
            font-size: 0.75rem;
            font-weight: 600;
            text-transform: uppercase;
        }
        
        .task-status.created { background: var(--bg-secondary); color: var(--text-secondary); }
        .task-status.planning { background: rgba(168, 85, 247, 0.2); color: var(--accent-purple); }
        .task-status.in_progress { background: rgba(0, 212, 255, 0.2); color: var(--accent-cyan); }
        .task-status.completed { background: rgba(34, 197, 94, 0.2); color: var(--accent-green); }
        .task-status.failed { background: rgba(239, 68, 68, 0.2); color: var(--accent-red); }
        
        .task-meta {
            display: flex;
            gap: 1rem;
            font-size: 0.8rem;
            color: var(--text-muted);
        }
        
        /* Sidebar - Task Details */
        .sidebar {
            display: flex;
            flex-direction: column;
            gap: 1.5rem;
        }
        
        .detail-card {
            background: var(--bg-card);
            border: 1px solid var(--border-color);
            border-radius: 1rem;
            overflow: hidden;
        }
        
        .detail-header {
            padding: 1.25rem 1.5rem;
            border-bottom: 1px solid var(--border-color);
            display: flex;
            justify-content: space-between;
            align-items: center;
        }
        
        .detail-header h3 {
            font-size: 1rem;
            display: flex;
            align-items: center;
            gap: 0.5rem;
        }
        
        .detail-content {
            padding: 1.5rem;
        }
        
        /* Progress Steps */
        .progress-steps {
            display: flex;
            flex-direction: column;
            gap: 1rem;
        }
        
        .step {
            display: flex;
            gap: 1rem;
            padding: 1rem;
            background: var(--bg-secondary);
            border-radius: 0.75rem;
            border: 1px solid var(--border-color);
            transition: all 0.3s ease;
        }
        
        .step.active {
            border-color: var(--accent-cyan);
            box-shadow: var(--glow-cyan);
        }
        
        .step.completed {
            border-color: var(--accent-green);
        }
        
        .step-icon {
            width: 40px;
            height: 40px;
            border-radius: 0.5rem;
            display: flex;
            align-items: center;
            justify-content: center;
            font-size: 1.25rem;
            background: var(--bg-tertiary);
        }
        
        .step.active .step-icon {
            background: rgba(0, 212, 255, 0.2);
        }
        
        .step.completed .step-icon {
            background: rgba(34, 197, 94, 0.2);
        }
        
        .step-info h4 {
            font-size: 0.9rem;
            margin-bottom: 0.25rem;
        }
        
        .step-info p {
            font-size: 0.8rem;
            color: var(--text-muted);
        }
        
        /* Output Section */
        .output-section {
            font-family: 'JetBrains Mono', monospace;
            font-size: 0.85rem;
            max-height: 300px;
            overflow-y: auto;
        }
        
        .output-section pre {
            white-space: pre-wrap;
            word-break: break-word;
            color: var(--text-secondary);
            line-height: 1.6;
        }
        
        /* Agents Grid */
        .agents-grid {
            display: grid;
            grid-template-columns: repeat(2, 1fr);
            gap: 1rem;
            padding: 1rem 1.5rem 1.5rem;
        }
        
        .agent-card {
            background: var(--bg-secondary);
            border-radius: 0.75rem;
            padding: 1rem;
            text-align: center;
            border: 1px solid var(--border-color);
        }
        
        .agent-icon {
            font-size: 2rem;
            margin-bottom: 0.5rem;
        }
        
        .agent-name {
            font-size: 0.9rem;
            font-weight: 600;
            margin-bottom: 0.25rem;
        }
        
        .agent-model {
            font-size: 0.75rem;
            color: var(--text-muted);
            font-family: 'JetBrains Mono', monospace;
        }
        
        /* Empty State */
        .empty-state {
            text-align: center;
            padding: 3rem;
            color: var(--text-muted);
        }
        
        .empty-state-icon {
            font-size: 3rem;
            margin-bottom: 1rem;
            opacity: 0.5;
        }
        
        /* Scrollbar */
        ::-webkit-scrollbar {
            width: 6px;
        }
        
        ::-webkit-scrollbar-track {
            background: var(--bg-secondary);
        }
        
        ::-webkit-scrollbar-thumb {
            background: var(--border-color);
            border-radius: 3px;
        }
        
        ::-webkit-scrollbar-thumb:hover {
            background: var(--text-muted);
        }
        
        /* Loading spinner */
        .spinner {
            width: 20px;
            height: 20px;
            border: 2px solid transparent;
            border-top-color: currentColor;
            border-radius: 50%;
            animation: spin 0.8s linear infinite;
        }
        
        @keyframes spin {
            to { transform: rotate(360deg); }
        }
        
        /* Toast notifications */
        .toast-container {
            position: fixed;
            bottom: 2rem;
            right: 2rem;
            display: flex;
            flex-direction: column;
            gap: 0.5rem;
            z-index: 1000;
        }
        
        .toast {
            background: var(--bg-card);
            border: 1px solid var(--border-color);
            border-radius: 0.75rem;
            padding: 1rem 1.5rem;
            display: flex;
            align-items: center;
            gap: 0.75rem;
            animation: slideIn 0.3s ease;
            box-shadow: 0 10px 40px rgba(0, 0, 0, 0.3);
        }
        
        .toast.success { border-left: 3px solid var(--accent-green); }
        .toast.error { border-left: 3px solid var(--accent-red); }
        .toast.info { border-left: 3px solid var(--accent-cyan); }
        
        @keyframes slideIn {
            from { transform: translateX(100%); opacity: 0; }
            to { transform: translateX(0); opacity: 1; }
        }
    </style>
</head>
<body>
    <div class="bg-pattern"></div>
    
    <div class="container">
        <header>
            <div class="logo">
                <h1>🚀 AI Orchestrator</h1>
            </div>
            <div class="status-indicators">
                <div class="status-dot" id="kafka-status">Kafka</div>
                <div class="status-dot" id="llm-status">LLM Provider</div>
                <div class="status-dot" id="ws-status">Live</div>
            </div>
        </header>
        
        <div class="task-input-section">
            <h2>✨ New Task</h2>
            <div class="input-wrapper">
                <textarea 
                    class="task-input" 
                    id="taskInput"
                    placeholder="Describe your task... e.g., Build a FastAPI backend that summarizes PDFs"
                    rows="2"
                ></textarea>
                <button class="submit-btn" id="submitBtn" onclick="submitTask()">
                    <span>Execute</span>
                    <span>→</span>
                </button>
            </div>
        </div>
        
        <div class="main-grid">
            <div class="task-list-section">
                <div class="section-header">
                    <h2>📋 Tasks</h2>
                    <span class="task-count" id="taskCount">0 tasks</span>
                </div>
                <div class="task-list" id="taskList">
                    <div class="empty-state">
                        <div class="empty-state-icon">📭</div>
                        <p>No tasks yet. Create one above!</p>
                    </div>
                </div>
            </div>
            
            <div class="sidebar">
                <div class="detail-card">
                    <div class="detail-header">
                        <h3>⚡ Progress</h3>
                        <span class="task-status" id="currentStatus">-</span>
                    </div>
                    <div class="detail-content">
                        <div class="progress-steps" id="progressSteps">
                            <div class="step">
                                <div class="step-icon">🎯</div>
                                <div class="step-info">
                                    <h4>Planning</h4>
                                    <p>Breaking down task...</p>
                                </div>
                            </div>
                            <div class="step">
                                <div class="step-icon">🔍</div>
                                <div class="step-info">
                                    <h4>Research</h4>
                                    <p>Gathering information...</p>
                                </div>
                            </div>
                            <div class="step">
                                <div class="step-icon">💻</div>
                                <div class="step-info">
                                    <h4>Coding</h4>
                                    <p>Generating code...</p>
                                </div>
                            </div>
                            <div class="step">
                                <div class="step-icon">📝</div>
                                <div class="step-info">
                                    <h4>Summarize</h4>
                                    <p>Creating final output...</p>
                                </div>
                            </div>
                        </div>
                    </div>
                </div>
                
                <div class="detail-card">
                    <div class="detail-header">
                        <h3>🤖 Agents</h3>
                    </div>
                    <div class="agents-grid" id="agentsGrid">
                        <!-- Agents loaded dynamically -->
                    </div>
                </div>
                
                <div class="detail-card">
                    <div class="detail-header">
                        <h3>📤 Output</h3>
                    </div>
                    <div class="detail-content output-section">
                        <pre id="outputContent">Select a task to view output...</pre>
                    </div>
                </div>
            </div>
        </div>
    </div>
    
    <div class="toast-container" id="toastContainer"></div>
    
    <script>
        let ws = null;
        let selectedTaskId = null;
        let tasks = [];
        
        // Initialize
        document.addEventListener('DOMContentLoaded', () => {
            connectWebSocket();
            loadTasks();
            loadAgents();
            checkStatus();
            
            // Enter key to submit
            document.getElementById('taskInput').addEventListener('keydown', (e) => {
                if (e.key === 'Enter' && !e.shiftKey) {
                    e.preventDefault();
                    submitTask();
                }
            });
        });
        
        // WebSocket connection
        function connectWebSocket() {
            const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
            ws = new WebSocket(`${protocol}//${window.location.host}/ws`);
            
            ws.onopen = () => {
                document.getElementById('ws-status').classList.remove('offline');
                showToast('Connected to server', 'success');
            };
            
            ws.onclose = () => {
                document.getElementById('ws-status').classList.add('offline');
                setTimeout(connectWebSocket, 3000);
            };
            
            ws.onmessage = (event) => {
                const data = JSON.parse(event.data);
                handleWebSocketMessage(data);
            };
            
            // Ping to keep alive
            setInterval(() => {
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({ type: 'ping' }));
                }
            }, 30000);
        }
        
        function handleWebSocketMessage(data) {
            switch (data.type) {
                case 'task_created':
                    loadTasks();
                    showToast('Task created!', 'info');
                    break;
                case 'task_update':
                    updateProgress(data);
                    break;
                case 'task_completed':
                    loadTasks();
                    if (data.task_id === selectedTaskId) {
                        loadTaskDetails(data.task_id);
                    }
                    showToast('Task completed! ✨', 'success');
                    break;
                case 'task_failed':
                    loadTasks();
                    showToast(`Task failed: ${data.error}`, 'error');
                    break;
            }
        }
        
        // API calls
        async function loadTasks() {
            try {
                const response = await fetch('/api/tasks');
                tasks = await response.json();
                renderTaskList();
            } catch (error) {
                console.error('Failed to load tasks:', error);
            }
        }
        
        async function loadAgents() {
            try {
                const response = await fetch('/api/agents');
                const agents = await response.json();
                renderAgents(agents);
            } catch (error) {
                console.error('Failed to load agents:', error);
            }
        }
        
        async function checkStatus() {
            try {
                const response = await fetch('/api/status');
                const status = await response.json();
                
                document.getElementById('kafka-status').classList.toggle(
                    'offline', status.kafka.status !== 'connected'
                );
                // Update LLM status
                document.getElementById('llm-status').classList.toggle(
                    'offline', status.llm.status !== 'running'
                );
                document.getElementById('llm-status').innerText = 'LLM: ' + (status.llm.provider || 'unknown');
                if (status.llm.status !== 'running') {
                    document.getElementById('llm-status').classList.add('offline');
                }
            } catch (error) {
                document.getElementById('kafka-status').classList.add('offline');
                document.getElementById('llm-status').classList.add('offline');
            }
        }
        
        async function submitTask() {
            const input = document.getElementById('taskInput');
            const content = input.value.trim();
            
            if (!content) return;
            
            const btn = document.getElementById('submitBtn');
            btn.disabled = true;
            btn.innerHTML = '<div class="spinner"></div><span>Running...</span>';
            
            try {
                const response = await fetch('/api/tasks', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ content })
                });
                
                const result = await response.json();
                input.value = '';
                selectedTaskId = result.id;
                loadTasks();
                
            } catch (error) {
                showToast('Failed to create task', 'error');
            } finally {
                btn.disabled = false;
                btn.innerHTML = '<span>Execute</span><span>→</span>';
            }
        }
        
        async function loadTaskDetails(taskId) {
            try {
                const response = await fetch(`/api/tasks/${taskId}`);
                const task = await response.json();
                renderTaskDetails(task);
            } catch (error) {
                console.error('Failed to load task details:', error);
            }
        }
        
        // Rendering
        function renderTaskList() {
            const container = document.getElementById('taskList');
            const countEl = document.getElementById('taskCount');
            
            countEl.textContent = `${tasks.length} task${tasks.length !== 1 ? 's' : ''}`;
            
            if (tasks.length === 0) {
                container.innerHTML = `
                    <div class="empty-state">
                        <div class="empty-state-icon">📭</div>
                        <p>No tasks yet. Create one above!</p>
                    </div>
                `;
                return;
            }
            
            container.innerHTML = tasks.map(task => `
                <div class="task-item ${task.id === selectedTaskId ? 'active' : ''}" 
                     onclick="selectTask('${task.id}')">
                    <div class="task-item-header">
                        <div class="task-content">${escapeHtml(task.content)}</div>
                        <span class="task-status ${task.status}">${task.status.replace('_', ' ')}</span>
                    </div>
                    <div class="task-meta">
                        <span>🕐 ${formatTime(task.created_at)}</span>
                        <span>📊 ${task.subtask_count} subtasks</span>
                    </div>
                </div>
            `).join('');
        }
        
        function renderAgents(agents) {
            const container = document.getElementById('agentsGrid');
            container.innerHTML = agents.map(agent => `
                <div class="agent-card">
                    <div class="agent-icon">${agent.icon}</div>
                    <div class="agent-name">${agent.name}</div>
                    <div class="agent-model">${agent.model}</div>
                </div>
            `).join('');
        }
        
        function renderTaskDetails(task) {
            const statusEl = document.getElementById('currentStatus');
            statusEl.textContent = task.status.replace('_', ' ');
            statusEl.className = `task-status ${task.status}`;
            
            const outputEl = document.getElementById('outputContent');
            if (task.final_output) {
                outputEl.textContent = JSON.stringify(task.final_output, null, 2);
            } else if (task.error) {
                outputEl.textContent = `Error: ${task.error}`;
            } else {
                outputEl.textContent = 'Task in progress...';
            }
            
            updateProgressSteps(task);
        }
        
        function updateProgressSteps(task) {
            const steps = document.querySelectorAll('.step');
            const statusMap = {
                'created': 0,
                'planning': 0,
                'planned': 1,
                'in_progress': 2,
                'collecting': 2,
                'summarizing': 3,
                'completed': 4,
                'failed': -1
            };
            
            const currentStep = statusMap[task.status] || 0;
            
            steps.forEach((step, index) => {
                step.classList.remove('active', 'completed');
                if (index < currentStep) {
                    step.classList.add('completed');
                } else if (index === currentStep && task.status !== 'completed') {
                    step.classList.add('active');
                } else if (task.status === 'completed') {
                    step.classList.add('completed');
                }
            });
        }
        
        function updateProgress(data) {
            if (data.task_id !== selectedTaskId) return;
            // Update UI based on progress updates
        }
        
        function selectTask(taskId) {
            selectedTaskId = taskId;
            renderTaskList();
            loadTaskDetails(taskId);
            
            if (ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify({ type: 'subscribe', task_id: taskId }));
            }
        }
        
        // Utilities
        function escapeHtml(text) {
            const div = document.createElement('div');
            div.textContent = text;
            return div.innerHTML;
        }
        
        function formatTime(isoString) {
            const date = new Date(isoString);
            return date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
        }
        
        function showToast(message, type = 'info') {
            const container = document.getElementById('toastContainer');
            const toast = document.createElement('div');
            toast.className = `toast ${type}`;
            toast.innerHTML = `
                <span>${type === 'success' ? '✓' : type === 'error' ? '✗' : 'ℹ'}</span>
                <span>${message}</span>
            `;
            container.appendChild(toast);
            
            setTimeout(() => toast.remove(), 4000);
        }
        
        // Status check interval
        setInterval(checkStatus, 30000);
    </script>
</body>
</html>"""


def run_server(host: str = "0.0.0.0", port: int = 8000):
    """Run the web server."""
    import uvicorn

    uvicorn.run(app, host=host, port=port)


if __name__ == "__main__":
    run_server()
