# 🚀 Distributed AI Orchestrator with Kafka

<div align="center">

![Python](https://img.shields.io/badge/Python-3.11+-blue.svg)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.5+-red.svg)
![LangChain](https://img.shields.io/badge/LangChain-0.1+-green.svg)
![Ollama](https://img.shields.io/badge/Ollama-Local%20LLM-purple.svg)

**A scalable execution engine for coordinating autonomous AI agents**

*Think of it as: **Airflow + LangChain Agents + Kafka + Ollama** for real-time AI workflow execution*

</div>

---

## 📌 Overview

This project is a **distributed orchestration system** where multiple AI agents (Planner, Researcher, Coder, Summarizer) act like microservices and communicate asynchronously through **Apache Kafka**.

It enables complex tasks to be:
- 🔄 **Broken down** into subtasks by a Planner agent
- 🚀 **Routed** to specialized agents for execution
- ⚡ **Executed in parallel** across distributed workers
- 📝 **Merged** into a coherent final output

## 🎯 Problem it Solves

Large AI tasks executed by a single LLM often suffer from:

| ❌ Problem | ✅ Our Solution |
|-----------|----------------|
| Hallucinations | Specialized agents with focused prompts |
| Poor modularity | Independent microservice architecture |
| No fault tolerance | Kafka event sourcing & replay |
| Difficult scalability | Horizontal agent scaling |
| No traceability | Complete event log & state reconstruction |

## 🧱 Tech Stack

| Layer | Technology |
|-------|------------|
| Core Runtime | Python 3.11+ |
| Agent Framework | LangChain |
| LLM | Ollama (local inference) |
| Event Streaming | Apache Kafka |
| State Storage | SQLite (event sourcing) |
| Deployment | Docker / Kubernetes |

## ⚙️ System Architecture

```
                       ┌──────────────────────────────┐
                       │        Task Manager          │
                       │ (Creates tasks, orchestrates)│
                       └──────────────┬───────────────┘
                                      │
                                      ▼
                           ┌──────────────────────┐
                           │ Kafka Topic: tasks   │◄──────────┐
                           └─────────────┬────────┘           │
                                         │                    Replay
                                         ▼                    History
                      ┌──────────────────────────────────────────┐
                      │               Kafka Cluster              │
                      │  tasks | planner | research | results   │
                      └────────────┬────────┬─────────┬─────────┘
                                   │        │         │
        ┌──────────────────────────┘        │         └───────────────────────┐
        ▼                                   ▼                                 ▼
┌─────────────────┐                ┌──────────────────┐             ┌────────────────────┐
│ Planner Agent   │                │ Research Agent   │             │ Code Agent         │
│ llama2 (Ollama) │                │ mistral (Ollama) │             │ codellama          │
└──────┬──────────┘                └─────────┬────────┘             └──────────┬─────────┘
       │                                     │                                 │
       ▼                                     ▼                                 ▼
Kafka Topic: planner               Kafka Topic: research              Kafka Topic: code
```

## 🚀 Quick Start

### Prerequisites

- Python 3.11+
- Docker & Docker Compose
- [Ollama](https://ollama.ai/) installed locally

### 1. Clone and Setup

```bash
# Clone the repository
cd aiorchestrator

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Copy environment config
cp config.example.env .env
```

### 2. Start Infrastructure

```bash
# Start Kafka and dependencies
docker-compose up -d zookeeper kafka

# Optional: Start Kafka UI for monitoring
docker-compose --profile ui up -d kafka-ui
```

### 3. Setup Ollama Models

```bash
# Pull required models
ollama pull llama2
ollama pull mistral
ollama pull codellama
```

### 4. Initialize Orchestrator

```bash
# Setup Kafka topics and database
python main.py setup

# Check system status
python main.py status
```

### 5. Run Your First Task

```bash
# Execute a task
python main.py run "Build me a FastAPI backend that summarizes PDFs"

# Or start interactive mode
python main.py interactive
```

## 🎮 CLI Commands

```bash
# Execute a single task
python main.py run "Your task description here"

# Interactive mode
python main.py interactive

# Setup infrastructure
python main.py setup

# Check status
python main.py status

# List available agents
python main.py agents

# Run demo
python main.py demo
```

## 🧠 Agent Types

### 🎯 Planner Agent
- **Model**: llama2
- **Role**: Analyzes complex tasks and breaks them into subtasks
- **Output**: Structured execution plan with dependencies

### 🔍 Researcher Agent
- **Model**: mistral
- **Role**: Gathers and analyzes information
- **Output**: Research findings with confidence scores

### 💻 Coder Agent
- **Model**: codellama
- **Role**: Writes, reviews, and refactors code
- **Output**: Production-ready code with documentation

### 📝 Summarizer Agent
- **Model**: llama2
- **Role**: Synthesizes results into polished outputs
- **Output**: Executive summaries and deliverables

## 📂 Project Structure

```
aiorchestrator/
│
├── config.py              # Configuration management
├── main.py                # CLI entry point
├── requirements.txt       # Python dependencies
│
├── orchestrator/          # Core orchestration logic
│   ├── manager.py         # Task manager & coordination
│   ├── router.py          # Agent routing & load balancing
│   └── state_store.py     # Event sourcing & state persistence
│
├── kafka/                 # Kafka utilities
│   ├── producer.py        # Event publishing
│   ├── consumer.py        # Event consumption
│   └── topics.py          # Topic management
│
├── agents/                # AI Agents
│   ├── base_agent.py      # Abstract base agent
│   ├── planner_agent.py   # Task planning
│   ├── researcher_agent.py # Information gathering
│   ├── coder_agent.py     # Code generation
│   └── summarizer_agent.py # Result synthesis
│
├── tools/                 # Agent capabilities
│   ├── shell.py           # Shell command execution
│   ├── file.py            # File operations
│   ├── web.py             # Web scraping
│   └── memory.py          # Agent memory
│
├── workers/               # Distributed workers
│   └── agent_worker.py    # Standalone agent process
│
├── docker-compose.yml     # Docker orchestration
└── Dockerfile             # Container definition
```

## 🔧 Configuration

Configure via environment variables or `.env` file:

```bash
# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_GROUP_ID=ai-orchestrator

# Ollama
OLLAMA_BASE_URL=http://localhost:11434
OLLAMA_PLANNER_MODEL=llama2
OLLAMA_RESEARCHER_MODEL=mistral
OLLAMA_CODER_MODEL=codellama
OLLAMA_SUMMARIZER_MODEL=llama2

# Agent Settings
AGENT_TIMEOUT_SECONDS=120
MAX_RETRIES=3

# Storage
STATE_STORE_PATH=./data/state.db
```

## 📊 Event Flow

```
User Input → Task Created → Planner → Subtasks Created
                              ↓
                    ┌─────────┴─────────┐
                    ↓                   ↓
               Researcher            Coder
                    ↓                   ↓
                    └─────────┬─────────┘
                              ↓
                         Summarizer
                              ↓
                       Final Output
```

Each step produces events to Kafka topics, enabling:
- **Replay**: Reconstruct any state from events
- **Audit**: Complete task history
- **Debugging**: Trace execution paths

## 🚀 Scaling

### Horizontal Scaling

```bash
# Run multiple research workers
docker-compose --profile workers up -d --scale researcher-worker=5

# Run multiple coder workers
docker-compose --profile workers up -d --scale coder-worker=3
```

### Kafka Partitioning

Topics are configured with multiple partitions for parallel processing:
- `tasks`: 3 partitions
- `research`: 3 partitions
- `code`: 3 partitions

## 🐳 Docker Deployment

### Development

```bash
# Start all services
docker-compose up -d

# With UI
docker-compose --profile ui up -d

# View logs
docker-compose logs -f orchestrator
```

### Production

```bash
# Build optimized image
docker build -t ai-orchestrator:latest .

# Deploy with workers
docker-compose --profile workers up -d
```

## 🛠️ Development

### Running Tests

```bash
# Install dev dependencies
pip install pytest pytest-asyncio pytest-cov

# Run tests
pytest tests/ -v

# With coverage
pytest tests/ --cov=. --cov-report=html
```

### Code Formatting

```bash
# Format code
black .
isort .

# Type checking
mypy .
```

## 📈 Monitoring

### Kafka UI
Access at `http://localhost:8080` when running with `--profile ui`

### Logs
Structured JSON logging with correlation IDs for distributed tracing.

## 🗺️ Roadmap

- [ ] **v1.1**: Web UI dashboard
- [ ] **v1.2**: Webhook integrations
- [ ] **v1.3**: Custom agent creation
- [ ] **v2.0**: Kubernetes operator
- [ ] **v2.1**: Multi-LLM support (OpenAI, Anthropic, etc.)
- [ ] **v2.2**: Real-time collaboration

## 🤝 Contributing

Contributions welcome! Please read our contributing guidelines.

## 📄 License

MIT License - see LICENSE file for details.

---

<div align="center">
Built with ❤️ for the AI community

**[Documentation](docs/)** · **[Report Bug](issues/)** · **[Request Feature](issues/)**
</div>

