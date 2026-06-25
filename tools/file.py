"""
File Tool - File system operations.
"""
import os
import asyncio
from pathlib import Path
from typing import Optional, List, Dict, Any
import structlog
from pydantic import BaseModel, Field
from langchain.tools import BaseTool

logger = structlog.get_logger(__name__)


class FileInfo(BaseModel):
    """Information about a file."""
    path: str
    name: str
    size: int
    is_directory: bool
    extension: Optional[str] = None
    modified_time: Optional[str] = None


class FileTool(BaseTool):
    """
    LangChain tool for file system operations.
    
    Supports:
    - Reading files
    - Writing files
    - Listing directories
    - File info
    """
    
    name: str = "file"
    description: str = """Perform file system operations.
    Input should be a JSON string with 'action' and parameters:
    - {"action": "read", "path": "/path/to/file"}
    - {"action": "write", "path": "/path/to/file", "content": "file content"}
    - {"action": "list", "path": "/path/to/directory"}
    - {"action": "info", "path": "/path/to/file"}
    """
    
    # Safety: restrict to certain directories
    allowed_paths: List[str] = Field(default_factory=lambda: [
        os.getcwd(),
        "/tmp",
    ])
    max_file_size: int = 1024 * 1024  # 1MB
    
    def _is_path_allowed(self, path: str) -> bool:
        """Check if path is within allowed directories."""
        abs_path = os.path.abspath(path)
        return any(
            abs_path.startswith(os.path.abspath(allowed))
            for allowed in self.allowed_paths
        )
    
    def _run(self, input_str: str) -> str:
        """Execute file operation synchronously."""
        import json
        
        try:
            params = json.loads(input_str)
        except json.JSONDecodeError:
            return "Error: Invalid JSON input"
        
        action = params.get("action")
        path = params.get("path")
        
        if not path:
            return "Error: 'path' is required"
        
        if not self._is_path_allowed(path):
            return f"Error: Path not allowed. Allowed paths: {self.allowed_paths}"
        
        if action == "read":
            return self._read_file(path)
        elif action == "write":
            content = params.get("content", "")
            return self._write_file(path, content)
        elif action == "list":
            return self._list_directory(path)
        elif action == "info":
            return self._get_file_info(path)
        else:
            return f"Error: Unknown action '{action}'. Use: read, write, list, info"
    
    async def _arun(self, input_str: str) -> str:
        """Execute file operation asynchronously."""
        # Run in executor for async compatibility
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, self._run, input_str)
    
    def _read_file(self, path: str) -> str:
        """Read a file."""
        try:
            file_path = Path(path)
            
            if not file_path.exists():
                return f"Error: File not found: {path}"
            
            if not file_path.is_file():
                return f"Error: Not a file: {path}"
            
            size = file_path.stat().st_size
            if size > self.max_file_size:
                return f"Error: File too large ({size} bytes). Max: {self.max_file_size}"
            
            content = file_path.read_text()
            
            logger.debug("File read", path=path, size=len(content))
            return content
            
        except Exception as e:
            logger.error("File read failed", path=path, error=str(e))
            return f"Error reading file: {str(e)}"
    
    def _write_file(self, path: str, content: str) -> str:
        """Write a file."""
        try:
            file_path = Path(path)
            
            # Create parent directories if needed
            file_path.parent.mkdir(parents=True, exist_ok=True)
            
            file_path.write_text(content)
            
            logger.info("File written", path=path, size=len(content))
            return f"Successfully wrote {len(content)} bytes to {path}"
            
        except Exception as e:
            logger.error("File write failed", path=path, error=str(e))
            return f"Error writing file: {str(e)}"
    
    def _list_directory(self, path: str) -> str:
        """List directory contents."""
        try:
            dir_path = Path(path)
            
            if not dir_path.exists():
                return f"Error: Directory not found: {path}"
            
            if not dir_path.is_dir():
                return f"Error: Not a directory: {path}"
            
            items = []
            for item in sorted(dir_path.iterdir()):
                prefix = "[DIR] " if item.is_dir() else "[FILE]"
                size = item.stat().st_size if item.is_file() else 0
                items.append(f"{prefix} {item.name} ({size} bytes)")
            
            if not items:
                return "Directory is empty"
            
            return "\n".join(items)
            
        except Exception as e:
            logger.error("List directory failed", path=path, error=str(e))
            return f"Error listing directory: {str(e)}"
    
    def _get_file_info(self, path: str) -> str:
        """Get file information."""
        import json
        from datetime import datetime
        
        try:
            file_path = Path(path)
            
            if not file_path.exists():
                return f"Error: Path not found: {path}"
            
            stat = file_path.stat()
            
            info = FileInfo(
                path=str(file_path.absolute()),
                name=file_path.name,
                size=stat.st_size,
                is_directory=file_path.is_dir(),
                extension=file_path.suffix if file_path.is_file() else None,
                modified_time=datetime.fromtimestamp(stat.st_mtime).isoformat()
            )
            
            return json.dumps(info.model_dump(), indent=2)
            
        except Exception as e:
            logger.error("Get file info failed", path=path, error=str(e))
            return f"Error getting file info: {str(e)}"


# Convenience functions
async def read_file(path: str) -> str:
    """Read a file asynchronously."""
    try:
        file_path = Path(path)
        if not file_path.exists():
            raise FileNotFoundError(f"File not found: {path}")
        
        loop = asyncio.get_event_loop()
        content = await loop.run_in_executor(None, file_path.read_text)
        return content
    except Exception as e:
        raise


async def write_file(path: str, content: str) -> None:
    """Write a file asynchronously."""
    try:
        file_path = Path(path)
        file_path.parent.mkdir(parents=True, exist_ok=True)
        
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, file_path.write_text, content)
    except Exception as e:
        raise


async def list_directory(path: str) -> List[FileInfo]:
    """List directory contents asynchronously."""
    from datetime import datetime
    
    dir_path = Path(path)
    if not dir_path.exists():
        raise FileNotFoundError(f"Directory not found: {path}")
    
    if not dir_path.is_dir():
        raise NotADirectoryError(f"Not a directory: {path}")
    
    items = []
    for item in dir_path.iterdir():
        stat = item.stat()
        items.append(FileInfo(
            path=str(item.absolute()),
            name=item.name,
            size=stat.st_size,
            is_directory=item.is_dir(),
            extension=item.suffix if item.is_file() else None,
            modified_time=datetime.fromtimestamp(stat.st_mtime).isoformat()
        ))
    
    return sorted(items, key=lambda x: (not x.is_directory, x.name))

