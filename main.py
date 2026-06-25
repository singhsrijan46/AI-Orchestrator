"""
Distributed AI Orchestrator - Main Entry Point

A scalable execution engine for coordinating autonomous AI agents
using Kafka for event-driven communication.
"""
import asyncio
import sys
from typing import Optional
import structlog
import typer
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.syntax import Syntax

from config import get_settings, Topics
from kafka.topics import ensure_topics_exist
from orchestrator import TaskManager, Task, TaskStatus
from agents import AgentMessage

# Configure structured logging
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        structlog.dev.ConsoleRenderer(colors=True)
    ],
    wrapper_class=structlog.stdlib.BoundLogger,
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger(__name__)
console = Console()
app = typer.Typer(
    name="orchestrator",
    help="🚀 Distributed AI Orchestrator - Coordinate AI agents at scale",
    add_completion=False,
)


def print_banner():
    """Print the application banner."""
    banner = """
╔═══════════════════════════════════════════════════════════════╗
║                                                               ║
║   🤖 Distributed AI Orchestrator                              ║
║                                                               ║
║   Coordinate AI agents with Kafka-powered event streaming     ║
║                                                               ║
╚═══════════════════════════════════════════════════════════════╝
    """
    console.print(Panel(banner, border_style="cyan"))


@app.command()
def run(
    task: str = typer.Argument(..., help="Task description to execute"),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Enable verbose output"),
):
    """
    Execute a task through the orchestrator.
    
    The task will be:
    1. Analyzed and broken into subtasks by the Planner
    2. Executed by specialized agents (Researcher, Coder, etc.)
    3. Summarized into a final output
    """
    print_banner()
    
    console.print(f"\n[bold cyan]📋 Task:[/bold cyan] {task}\n")
    
    async def execute():
        manager = TaskManager()
        
        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            console=console,
        ) as progress:
            # Create task
            progress_task = progress.add_task("[cyan]Creating task...", total=None)
            task_obj = await manager.create_task(task)
            
            # Execute
            progress.update(progress_task, description="[cyan]Executing task...")
            result = await manager.execute_task(task_obj)
            
            progress.update(progress_task, description="[green]Complete!")
        
        return result
    
    try:
        result = asyncio.run(execute())
        
        # Display results
        if result.status == TaskStatus.COMPLETED:
            console.print("\n[bold green]✅ Task Completed Successfully![/bold green]\n")
            
            if result.final_output:
                output = result.final_output
                
                # Executive Summary
                if "executive_summary" in output:
                    console.print(Panel(
                        output["executive_summary"],
                        title="📝 Executive Summary",
                        border_style="green"
                    ))
                
                # Key Takeaways
                if "key_takeaways" in output and output["key_takeaways"]:
                    console.print("\n[bold]🎯 Key Takeaways:[/bold]")
                    for takeaway in output["key_takeaways"]:
                        console.print(f"  • {takeaway}")
                
                # Deliverables
                if "deliverables" in output and output["deliverables"]:
                    console.print("\n[bold]📦 Deliverables:[/bold]")
                    for deliverable in output["deliverables"]:
                        console.print(f"  • {deliverable.get('name', 'Unknown')}: {deliverable.get('description', '')}")
                
                # Next Steps
                if "next_steps" in output and output["next_steps"]:
                    console.print("\n[bold]👉 Next Steps:[/bold]")
                    for step in output["next_steps"]:
                        console.print(f"  • {step}")
        else:
            console.print(f"\n[bold red]❌ Task Failed[/bold red]")
            console.print(f"Error: {result.error}")
            
    except Exception as e:
        console.print(f"\n[bold red]Error:[/bold red] {str(e)}")
        if verbose:
            console.print_exception()
        raise typer.Exit(1)


@app.command()
def setup():
    """
    Set up the orchestrator infrastructure.
    
    Creates Kafka topics and initializes the database.
    """
    print_banner()
    console.print("[cyan]🔧 Setting up infrastructure...[/cyan]\n")
    
    settings = get_settings()
    
    # Create Kafka topics
    console.print("[dim]Creating Kafka topics...[/dim]")
    try:
        results = ensure_topics_exist()
        
        table = Table(title="Kafka Topics")
        table.add_column("Topic", style="cyan")
        table.add_column("Status", style="green")
        
        for topic, success in results.items():
            status = "✅ Created/Exists" if success else "❌ Failed"
            table.add_row(topic, status)
        
        console.print(table)
        
    except Exception as e:
        console.print(f"[yellow]⚠️  Could not connect to Kafka: {e}[/yellow]")
        console.print("[dim]Make sure Kafka is running at {settings.kafka.bootstrap_servers}[/dim]")
    
    # Create data directory
    from pathlib import Path
    data_dir = Path(settings.state_store_path).parent
    data_dir.mkdir(parents=True, exist_ok=True)
    console.print(f"\n[green]✅ Data directory created: {data_dir}[/green]")
    
    console.print("\n[bold green]Setup complete![/bold green]")


@app.command()
def status():
    """
    Check the status of orchestrator components.
    """
    print_banner()
    settings = get_settings()
    
    console.print("[cyan]📊 System Status[/cyan]\n")
    
    table = Table(title="Component Status")
    table.add_column("Component", style="cyan")
    table.add_column("Status", style="green")
    table.add_column("Details")
    
    # Kafka
    try:
        from kafka.topics import TopicManager
        manager = TopicManager()
        topics = manager.list_topics()
        table.add_row("Kafka", "✅ Connected", f"{len(topics)} topics")
    except Exception as e:
        table.add_row("Kafka", "❌ Disconnected", str(e)[:50])
    
    # Ollama
    try:
        import httpx
        response = httpx.get(f"{settings.ollama.base_url}/api/tags", timeout=5)
        if response.status_code == 200:
            models = response.json().get("models", [])
            table.add_row("Ollama", "✅ Running", f"{len(models)} models")
        else:
            table.add_row("Ollama", "⚠️  Error", f"Status: {response.status_code}")
    except Exception as e:
        table.add_row("Ollama", "❌ Not Running", str(e)[:50])
    
    # State Store
    from pathlib import Path
    db_path = Path(settings.state_store_path)
    if db_path.exists():
        size = db_path.stat().st_size
        table.add_row("State Store", "✅ Available", f"{size} bytes")
    else:
        table.add_row("State Store", "⚠️  Not Created", "Run 'setup' first")
    
    console.print(table)


@app.command()
def agents():
    """
    List available AI agents and their capabilities.
    """
    print_banner()
    
    table = Table(title="Available Agents")
    table.add_column("Agent", style="cyan")
    table.add_column("Model", style="green")
    table.add_column("Description")
    
    settings = get_settings()
    
    table.add_row(
        "🎯 Planner",
        settings.ollama.planner_model,
        "Breaks complex tasks into subtasks"
    )
    table.add_row(
        "🔍 Researcher", 
        settings.ollama.researcher_model,
        "Gathers and analyzes information"
    )
    table.add_row(
        "💻 Coder",
        settings.ollama.coder_model,
        "Writes and refactors code"
    )
    table.add_row(
        "📝 Summarizer",
        settings.ollama.summarizer_model,
        "Synthesizes results into final outputs"
    )
    
    console.print(table)
    
    console.print("\n[dim]Configure models in .env or environment variables[/dim]")


@app.command()
def demo():
    """
    Run a demo task to test the orchestrator.
    """
    print_banner()
    console.print("[cyan]🎮 Running Demo...[/cyan]\n")
    
    demo_task = "Research the best practices for Python FastAPI development and create a simple hello world API"
    
    console.print(f"[bold]Demo Task:[/bold] {demo_task}\n")
    
    # Call the run command
    run(task=demo_task, verbose=True)


@app.command()
def interactive():
    """
    Start an interactive session with the orchestrator.
    """
    print_banner()
    console.print("[cyan]🎯 Interactive Mode[/cyan]")
    console.print("[dim]Enter tasks to execute. Type 'exit' to quit.[/dim]\n")
    
    while True:
        try:
            task_input = console.input("[bold cyan]Task> [/bold cyan]")
            
            if task_input.lower() in ('exit', 'quit', 'q'):
                console.print("[yellow]Goodbye! 👋[/yellow]")
                break
            
            if not task_input.strip():
                continue
            
            run(task=task_input, verbose=False)
            console.print()  # Blank line between tasks
            
        except KeyboardInterrupt:
            console.print("\n[yellow]Interrupted. Type 'exit' to quit.[/yellow]")
        except Exception as e:
            console.print(f"[red]Error: {e}[/red]")


@app.command()
def ui(
    host: str = typer.Option("0.0.0.0", "--host", "-h", help="Host to bind to"),
    port: int = typer.Option(8000, "--port", "-p", help="Port to bind to"),
):
    """
    Start the interactive web UI.
    
    Opens a beautiful web interface for managing tasks, viewing progress,
    and monitoring agents in real-time.
    """
    print_banner()
    
    console.print(f"[bold cyan]🌐 Starting Web UI...[/bold cyan]\n")
    console.print(f"  [dim]URL:[/dim]  [bold green]http://{host if host != '0.0.0.0' else 'localhost'}:{port}[/bold green]")
    console.print(f"  [dim]Host:[/dim] {host}")
    console.print(f"  [dim]Port:[/dim] {port}\n")
    console.print("[dim]Press Ctrl+C to stop the server[/dim]\n")
    
    try:
        from web.app import run_server
        run_server(host=host, port=port)
    except ImportError as e:
        console.print(f"[red]Error: Web dependencies not installed.[/red]")
        console.print(f"[dim]Run: pip install fastapi uvicorn websockets jinja2 sse-starlette[/dim]")
        raise typer.Exit(1)
    except Exception as e:
        console.print(f"[red]Error starting server: {e}[/red]")
        raise typer.Exit(1)


def main():
    """Main entry point."""
    app()


if __name__ == "__main__":
    main()

