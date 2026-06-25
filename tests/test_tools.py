"""Tests for Agent Tools."""
import pytest
import json
import tempfile
from pathlib import Path
from unittest.mock import patch, MagicMock

from tools.shell import ShellTool, run_command, CommandResult
from tools.file import FileTool, read_file, write_file, list_directory, FileInfo
from tools.memory import MemoryTool, AgentMemory, MemoryEntry


class TestShellTool:
    """Tests for ShellTool."""
    
    def test_tool_initialization(self):
        """Test shell tool initialization."""
        tool = ShellTool()
        
        assert tool.name == "shell"
        assert "execute" in tool.description.lower()
    
    def test_command_allowlist(self):
        """Test command allowlist validation."""
        tool = ShellTool()
        
        # Allowed command
        assert tool._is_command_allowed("ls -la")
        assert tool._is_command_allowed("python script.py")
        
        # Not allowed
        assert not tool._is_command_allowed("rm -rf /")
        assert not tool._is_command_allowed("sudo something")
    
    def test_run_allowed_command(self):
        """Test running an allowed command."""
        tool = ShellTool()
        
        result = tool._run("echo 'hello'")
        
        assert "Return code: 0" in result
        assert "hello" in result
    
    def test_run_blocked_command(self):
        """Test running a blocked command."""
        tool = ShellTool()
        
        result = tool._run("sudo rm -rf /")
        
        assert "Error" in result
        assert "not allowed" in result.lower()
    
    @pytest.mark.asyncio
    async def test_run_command_function(self):
        """Test run_command convenience function."""
        result = await run_command("echo 'test'", allowed_commands=["echo"])
        
        assert isinstance(result, CommandResult)
        assert result.success
        assert "test" in result.stdout


class TestFileTool:
    """Tests for FileTool."""
    
    def test_tool_initialization(self):
        """Test file tool initialization."""
        tool = FileTool()
        
        assert tool.name == "file"
    
    def test_read_file(self):
        """Test reading a file."""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.txt', delete=False) as f:
            f.write("Test content")
            temp_path = f.name
        
        try:
            tool = FileTool()
            tool.allowed_paths = [str(Path(temp_path).parent)]
            
            result = tool._run(json.dumps({
                "action": "read",
                "path": temp_path
            }))
            
            assert "Test content" in result
        finally:
            Path(temp_path).unlink()
    
    def test_write_file(self):
        """Test writing a file."""
        with tempfile.TemporaryDirectory() as tmpdir:
            tool = FileTool()
            tool.allowed_paths = [tmpdir]
            
            file_path = str(Path(tmpdir) / "test.txt")
            
            result = tool._run(json.dumps({
                "action": "write",
                "path": file_path,
                "content": "New content"
            }))
            
            assert "Successfully wrote" in result
            assert Path(file_path).read_text() == "New content"
    
    def test_list_directory(self):
        """Test listing a directory."""
        with tempfile.TemporaryDirectory() as tmpdir:
            # Create some files
            (Path(tmpdir) / "file1.txt").write_text("content")
            (Path(tmpdir) / "file2.txt").write_text("content")
            (Path(tmpdir) / "subdir").mkdir()
            
            tool = FileTool()
            tool.allowed_paths = [tmpdir]
            
            result = tool._run(json.dumps({
                "action": "list",
                "path": tmpdir
            }))
            
            assert "file1.txt" in result
            assert "file2.txt" in result
            assert "[DIR]" in result
    
    def test_get_file_info(self):
        """Test getting file info."""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.txt', delete=False) as f:
            f.write("Test content")
            temp_path = f.name
        
        try:
            tool = FileTool()
            tool.allowed_paths = [str(Path(temp_path).parent)]
            
            result = tool._run(json.dumps({
                "action": "info",
                "path": temp_path
            }))
            
            info = json.loads(result)
            assert info["size"] == 12
            assert info["extension"] == ".txt"
            assert not info["is_directory"]
        finally:
            Path(temp_path).unlink()
    
    def test_path_not_allowed(self):
        """Test accessing non-allowed path."""
        tool = FileTool()
        tool.allowed_paths = ["/some/specific/path"]
        
        result = tool._run(json.dumps({
            "action": "read",
            "path": "/etc/passwd"
        }))
        
        assert "Error" in result
        assert "not allowed" in result.lower()


class TestMemoryTool:
    """Tests for MemoryTool."""
    
    def test_memory_store_and_retrieve(self):
        """Test storing and retrieving from memory."""
        memory = AgentMemory()
        
        entry = memory.store("test_key", "test_value", tags=["tag1"])
        
        assert memory.retrieve("test_key") == "test_value"
        assert entry.tags == ["tag1"]
    
    def test_memory_search_by_tag(self):
        """Test searching memory by tag."""
        memory = AgentMemory()
        
        memory.store("key1", "value1", tags=["important"])
        memory.store("key2", "value2", tags=["other"])
        memory.store("key3", "value3", tags=["important"])
        
        results = memory.search_by_tag("important")
        
        assert len(results) == 2
    
    def test_memory_search_by_query(self):
        """Test searching memory by query."""
        memory = AgentMemory()
        
        memory.store("user_name", "John Doe")
        memory.store("user_email", "john@example.com")
        memory.store("product_name", "Widget")
        
        results = memory.search(query="user")
        
        assert len(results) == 2
    
    def test_memory_delete(self):
        """Test deleting from memory."""
        memory = AgentMemory()
        
        memory.store("to_delete", "value")
        assert memory.retrieve("to_delete") == "value"
        
        memory.delete("to_delete")
        assert memory.retrieve("to_delete") is None
    
    def test_memory_persistence(self):
        """Test memory persistence to disk."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "memory.json"
            
            # Create and store
            memory1 = AgentMemory(persistence_path=str(db_path))
            memory1.store("persistent_key", "persistent_value")
            
            # Create new instance and verify load
            memory2 = AgentMemory(persistence_path=str(db_path))
            assert memory2.retrieve("persistent_key") == "persistent_value"
    
    def test_memory_tool_interface(self):
        """Test MemoryTool LangChain interface."""
        tool = MemoryTool()
        
        # Store
        result = tool._run(json.dumps({
            "action": "store",
            "key": "tool_key",
            "value": "tool_value",
            "tags": ["test"]
        }))
        assert "Stored" in result
        
        # Retrieve
        result = tool._run(json.dumps({
            "action": "retrieve",
            "key": "tool_key"
        }))
        assert "tool_value" in result
        
        # Search
        result = tool._run(json.dumps({
            "action": "search",
            "query": "tool"
        }))
        assert "tool_key" in result
        
        # Stats
        result = tool._run(json.dumps({
            "action": "stats"
        }))
        stats = json.loads(result)
        assert stats["total_entries"] >= 1
    
    def test_memory_max_entries(self):
        """Test memory enforces max entries limit."""
        memory = AgentMemory(max_entries=5)
        
        for i in range(10):
            memory.store(f"key_{i}", f"value_{i}")
        
        stats = memory.get_stats()
        assert stats["total_entries"] == 5


class TestConvenienceFunctions:
    """Tests for convenience functions."""
    
    @pytest.mark.asyncio
    async def test_read_file_function(self):
        """Test read_file convenience function."""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.txt', delete=False) as f:
            f.write("Async content")
            temp_path = f.name
        
        try:
            content = await read_file(temp_path)
            assert content == "Async content"
        finally:
            Path(temp_path).unlink()
    
    @pytest.mark.asyncio
    async def test_write_file_function(self):
        """Test write_file convenience function."""
        with tempfile.TemporaryDirectory() as tmpdir:
            file_path = str(Path(tmpdir) / "async_test.txt")
            
            await write_file(file_path, "Async write content")
            
            assert Path(file_path).read_text() == "Async write content"
    
    @pytest.mark.asyncio
    async def test_list_directory_function(self):
        """Test list_directory convenience function."""
        with tempfile.TemporaryDirectory() as tmpdir:
            (Path(tmpdir) / "file.txt").write_text("content")
            (Path(tmpdir) / "subdir").mkdir()
            
            items = await list_directory(tmpdir)
            
            assert len(items) == 2
            assert all(isinstance(item, FileInfo) for item in items)

