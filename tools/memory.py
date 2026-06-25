"""
Memory Tool - Agent memory and context management.
"""
import asyncio
import json
from typing import Optional, List, Dict, Any
from datetime import datetime
from pathlib import Path
import uuid
import structlog
from pydantic import BaseModel, Field
from langchain.tools import BaseTool

logger = structlog.get_logger(__name__)


class MemoryEntry(BaseModel):
    """A single memory entry."""
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    key: str
    value: Any
    tags: List[str] = Field(default_factory=list)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
    access_count: int = 0
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }


class AgentMemory:
    """
    Memory store for agents.
    
    Features:
    - Key-value storage
    - Tag-based retrieval
    - Persistence to disk
    - Automatic cleanup of old entries
    """
    
    def __init__(
        self,
        persistence_path: Optional[str] = None,
        max_entries: int = 1000
    ):
        self.persistence_path = Path(persistence_path) if persistence_path else None
        self.max_entries = max_entries
        self._memory: Dict[str, MemoryEntry] = {}
        self._tag_index: Dict[str, List[str]] = {}  # tag -> list of entry IDs
        
        # Load from disk if available
        if self.persistence_path and self.persistence_path.exists():
            self._load_from_disk()
        
        logger.debug("AgentMemory initialized", max_entries=max_entries)
    
    def store(
        self,
        key: str,
        value: Any,
        tags: Optional[List[str]] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> MemoryEntry:
        """
        Store a value in memory.
        
        Args:
            key: Unique key for the entry
            value: Value to store (must be JSON serializable)
            tags: Optional tags for categorization
            metadata: Optional additional metadata
            
        Returns:
            Created MemoryEntry
        """
        tags = tags or []
        metadata = metadata or {}
        
        # Check if key exists
        if key in self._memory:
            entry = self._memory[key]
            entry.value = value
            entry.tags = tags
            entry.metadata.update(metadata)
            entry.updated_at = datetime.utcnow()
        else:
            entry = MemoryEntry(
                key=key,
                value=value,
                tags=tags,
                metadata=metadata
            )
            self._memory[key] = entry
        
        # Update tag index
        for tag in tags:
            if tag not in self._tag_index:
                self._tag_index[tag] = []
            if entry.id not in self._tag_index[tag]:
                self._tag_index[tag].append(entry.id)
        
        # Enforce max entries
        self._enforce_limit()
        
        # Persist if path configured
        if self.persistence_path:
            self._save_to_disk()
        
        logger.debug("Memory stored", key=key, tags=tags)
        return entry
    
    def retrieve(self, key: str) -> Optional[Any]:
        """
        Retrieve a value by key.
        
        Args:
            key: Key to look up
            
        Returns:
            Stored value or None
        """
        entry = self._memory.get(key)
        if entry:
            entry.access_count += 1
            return entry.value
        return None
    
    def get_entry(self, key: str) -> Optional[MemoryEntry]:
        """Get the full memory entry."""
        return self._memory.get(key)
    
    def search_by_tag(self, tag: str) -> List[MemoryEntry]:
        """
        Search entries by tag.
        
        Args:
            tag: Tag to search for
            
        Returns:
            List of matching entries
        """
        entry_ids = self._tag_index.get(tag, [])
        entries = []
        for entry in self._memory.values():
            if entry.id in entry_ids:
                entries.append(entry)
        return entries
    
    def search(
        self,
        query: Optional[str] = None,
        tags: Optional[List[str]] = None,
        limit: int = 10
    ) -> List[MemoryEntry]:
        """
        Search memory with multiple criteria.
        
        Args:
            query: Text to search in keys and values
            tags: Tags to filter by
            limit: Maximum results
            
        Returns:
            List of matching entries
        """
        results = []
        
        for entry in self._memory.values():
            # Tag filter
            if tags and not any(t in entry.tags for t in tags):
                continue
            
            # Query filter
            if query:
                query_lower = query.lower()
                key_match = query_lower in entry.key.lower()
                value_match = query_lower in str(entry.value).lower()
                if not (key_match or value_match):
                    continue
            
            results.append(entry)
        
        # Sort by access count (most accessed first)
        results.sort(key=lambda x: x.access_count, reverse=True)
        
        return results[:limit]
    
    def delete(self, key: str) -> bool:
        """
        Delete an entry.
        
        Args:
            key: Key to delete
            
        Returns:
            True if deleted, False if not found
        """
        if key not in self._memory:
            return False
        
        entry = self._memory[key]
        
        # Remove from tag index
        for tag in entry.tags:
            if tag in self._tag_index and entry.id in self._tag_index[tag]:
                self._tag_index[tag].remove(entry.id)
        
        del self._memory[key]
        
        # Persist
        if self.persistence_path:
            self._save_to_disk()
        
        logger.debug("Memory deleted", key=key)
        return True
    
    def clear(self, tag: Optional[str] = None) -> int:
        """
        Clear memory entries.
        
        Args:
            tag: If provided, only clear entries with this tag
            
        Returns:
            Number of entries cleared
        """
        if tag:
            entries_to_delete = self.search_by_tag(tag)
            for entry in entries_to_delete:
                self.delete(entry.key)
            return len(entries_to_delete)
        else:
            count = len(self._memory)
            self._memory.clear()
            self._tag_index.clear()
            
            if self.persistence_path:
                self._save_to_disk()
            
            return count
    
    def get_stats(self) -> Dict[str, Any]:
        """Get memory statistics."""
        return {
            "total_entries": len(self._memory),
            "tags": list(self._tag_index.keys()),
            "tag_counts": {tag: len(ids) for tag, ids in self._tag_index.items()},
            "most_accessed": sorted(
                [(e.key, e.access_count) for e in self._memory.values()],
                key=lambda x: x[1],
                reverse=True
            )[:5]
        }
    
    def _enforce_limit(self):
        """Remove oldest entries if over limit."""
        if len(self._memory) <= self.max_entries:
            return
        
        # Sort by update time (oldest first)
        sorted_entries = sorted(
            self._memory.values(),
            key=lambda x: x.updated_at
        )
        
        # Remove oldest
        to_remove = len(self._memory) - self.max_entries
        for entry in sorted_entries[:to_remove]:
            self.delete(entry.key)
        
        logger.debug("Memory limit enforced", removed=to_remove)
    
    def _save_to_disk(self):
        """Persist memory to disk."""
        if not self.persistence_path:
            return
        
        try:
            self.persistence_path.parent.mkdir(parents=True, exist_ok=True)
            
            data = {
                "memory": {
                    key: entry.model_dump(mode='json')
                    for key, entry in self._memory.items()
                },
                "tag_index": self._tag_index
            }
            
            self.persistence_path.write_text(json.dumps(data, indent=2))
            
        except Exception as e:
            logger.error("Failed to save memory to disk", error=str(e))
    
    def _load_from_disk(self):
        """Load memory from disk."""
        if not self.persistence_path or not self.persistence_path.exists():
            return
        
        try:
            data = json.loads(self.persistence_path.read_text())
            
            for key, entry_data in data.get("memory", {}).items():
                # Convert ISO strings back to datetime
                if "created_at" in entry_data:
                    entry_data["created_at"] = datetime.fromisoformat(entry_data["created_at"])
                if "updated_at" in entry_data:
                    entry_data["updated_at"] = datetime.fromisoformat(entry_data["updated_at"])
                
                self._memory[key] = MemoryEntry(**entry_data)
            
            self._tag_index = data.get("tag_index", {})
            
            logger.info("Memory loaded from disk", entries=len(self._memory))
            
        except Exception as e:
            logger.error("Failed to load memory from disk", error=str(e))


class MemoryTool(BaseTool):
    """
    LangChain tool for memory operations.
    """
    
    name: str = "memory"
    description: str = """Store and retrieve information from memory.
    Input should be a JSON string with 'action' and parameters:
    - {"action": "store", "key": "unique_key", "value": "data", "tags": ["tag1"]}
    - {"action": "retrieve", "key": "unique_key"}
    - {"action": "search", "query": "search term", "tags": ["tag1"]}
    - {"action": "delete", "key": "unique_key"}
    - {"action": "stats"}
    """
    
    memory: AgentMemory = Field(default_factory=AgentMemory)
    
    def _run(self, input_str: str) -> str:
        """Execute memory operation."""
        try:
            params = json.loads(input_str)
        except json.JSONDecodeError:
            return "Error: Invalid JSON input"
        
        action = params.get("action")
        
        if action == "store":
            key = params.get("key")
            value = params.get("value")
            tags = params.get("tags", [])
            
            if not key or value is None:
                return "Error: 'key' and 'value' are required for store"
            
            entry = self.memory.store(key, value, tags)
            return f"Stored value with key '{key}' (tags: {tags})"
        
        elif action == "retrieve":
            key = params.get("key")
            if not key:
                return "Error: 'key' is required for retrieve"
            
            value = self.memory.retrieve(key)
            if value is None:
                return f"No value found for key '{key}'"
            
            return json.dumps(value) if not isinstance(value, str) else value
        
        elif action == "search":
            query = params.get("query")
            tags = params.get("tags")
            limit = params.get("limit", 10)
            
            results = self.memory.search(query, tags, limit)
            
            if not results:
                return "No matching entries found"
            
            output = []
            for entry in results:
                output.append(f"- {entry.key}: {entry.value} (tags: {entry.tags})")
            
            return "\n".join(output)
        
        elif action == "delete":
            key = params.get("key")
            if not key:
                return "Error: 'key' is required for delete"
            
            if self.memory.delete(key):
                return f"Deleted entry with key '{key}'"
            return f"No entry found with key '{key}'"
        
        elif action == "stats":
            stats = self.memory.get_stats()
            return json.dumps(stats, indent=2)
        
        else:
            return f"Error: Unknown action '{action}'. Use: store, retrieve, search, delete, stats"
    
    async def _arun(self, input_str: str) -> str:
        """Execute memory operation asynchronously."""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, self._run, input_str)

