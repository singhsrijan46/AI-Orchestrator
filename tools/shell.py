"""
Shell Tool - Execute shell commands safely.
"""
import asyncio
import subprocess
import shlex
from typing import Optional, List, Dict, Any
import structlog
from pydantic import BaseModel, Field
from langchain.tools import BaseTool

logger = structlog.get_logger(__name__)


class CommandResult(BaseModel):
    """Result of a shell command execution."""
    command: str
    return_code: int
    stdout: str
    stderr: str
    success: bool
    execution_time_ms: int


class ShellTool(BaseTool):
    """
    LangChain tool for executing shell commands.
    
    Safety features:
    - Command allowlist
    - Timeout limits
    - Output truncation
    """
    
    name: str = "shell"
    description: str = """Execute shell commands safely. 
    Use this to run system commands, scripts, or check system state.
    Input should be a valid shell command string.
    Returns stdout, stderr, and return code."""
    
    # Safety settings
    allowed_commands: List[str] = Field(default_factory=lambda: [
        "ls", "cat", "head", "tail", "grep", "find", "wc",
        "python", "python3", "pip", "node", "npm", "npx",
        "git", "curl", "wget", "echo", "pwd", "date",
        "mkdir", "touch", "cp", "mv", "rm",
    ])
    timeout_seconds: int = 30
    max_output_length: int = 10000
    
    def _is_command_allowed(self, command: str) -> bool:
        """Check if command is in allowlist."""
        try:
            parts = shlex.split(command)
            if not parts:
                return False
            cmd = parts[0].split("/")[-1]  # Handle full paths
            return cmd in self.allowed_commands
        except ValueError:
            return False
    
    def _run(self, command: str) -> str:
        """Execute the command synchronously."""
        import time
        
        # Validate command
        if not self._is_command_allowed(command):
            return f"Error: Command not allowed. Allowed commands: {', '.join(self.allowed_commands)}"
        
        start_time = time.time()
        
        try:
            result = subprocess.run(
                command,
                shell=True,
                capture_output=True,
                text=True,
                timeout=self.timeout_seconds,
                cwd=None  # Use current directory
            )
            
            execution_time = int((time.time() - start_time) * 1000)
            
            stdout = result.stdout[:self.max_output_length]
            stderr = result.stderr[:self.max_output_length]
            
            if len(result.stdout) > self.max_output_length:
                stdout += "\n... (output truncated)"
            if len(result.stderr) > self.max_output_length:
                stderr += "\n... (output truncated)"
            
            output = f"Return code: {result.returncode}\n"
            if stdout:
                output += f"\nSTDOUT:\n{stdout}"
            if stderr:
                output += f"\nSTDERR:\n{stderr}"
            
            logger.info(
                "Command executed",
                command=command[:100],
                return_code=result.returncode,
                execution_time_ms=execution_time
            )
            
            return output
            
        except subprocess.TimeoutExpired:
            logger.warning("Command timed out", command=command[:100])
            return f"Error: Command timed out after {self.timeout_seconds} seconds"
            
        except Exception as e:
            logger.error("Command failed", command=command[:100], error=str(e))
            return f"Error: {str(e)}"
    
    async def _arun(self, command: str) -> str:
        """Execute the command asynchronously."""
        import time
        
        # Validate command
        if not self._is_command_allowed(command):
            return f"Error: Command not allowed. Allowed commands: {', '.join(self.allowed_commands)}"
        
        start_time = time.time()
        
        try:
            process = await asyncio.create_subprocess_shell(
                command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            
            try:
                stdout, stderr = await asyncio.wait_for(
                    process.communicate(),
                    timeout=self.timeout_seconds
                )
            except asyncio.TimeoutError:
                process.kill()
                await process.wait()
                return f"Error: Command timed out after {self.timeout_seconds} seconds"
            
            execution_time = int((time.time() - start_time) * 1000)
            
            stdout_str = stdout.decode()[:self.max_output_length]
            stderr_str = stderr.decode()[:self.max_output_length]
            
            output = f"Return code: {process.returncode}\n"
            if stdout_str:
                output += f"\nSTDOUT:\n{stdout_str}"
            if stderr_str:
                output += f"\nSTDERR:\n{stderr_str}"
            
            logger.info(
                "Async command executed",
                command=command[:100],
                return_code=process.returncode,
                execution_time_ms=execution_time
            )
            
            return output
            
        except Exception as e:
            logger.error("Async command failed", command=command[:100], error=str(e))
            return f"Error: {str(e)}"


async def run_command(
    command: str,
    timeout: int = 30,
    allowed_commands: Optional[List[str]] = None
) -> CommandResult:
    """
    Convenience function to run a shell command.
    
    Args:
        command: Command to execute
        timeout: Timeout in seconds
        allowed_commands: Optional list of allowed commands
        
    Returns:
        CommandResult with execution details
    """
    import time
    
    tool = ShellTool(timeout_seconds=timeout)
    if allowed_commands:
        tool.allowed_commands = allowed_commands
    
    start_time = time.time()
    
    try:
        # Use subprocess directly for more control
        process = await asyncio.create_subprocess_shell(
            command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )
        
        try:
            stdout, stderr = await asyncio.wait_for(
                process.communicate(),
                timeout=timeout
            )
        except asyncio.TimeoutError:
            process.kill()
            await process.wait()
            return CommandResult(
                command=command,
                return_code=-1,
                stdout="",
                stderr="Command timed out",
                success=False,
                execution_time_ms=int((time.time() - start_time) * 1000)
            )
        
        execution_time = int((time.time() - start_time) * 1000)
        
        return CommandResult(
            command=command,
            return_code=process.returncode,
            stdout=stdout.decode(),
            stderr=stderr.decode(),
            success=process.returncode == 0,
            execution_time_ms=execution_time
        )
        
    except Exception as e:
        return CommandResult(
            command=command,
            return_code=-1,
            stdout="",
            stderr=str(e),
            success=False,
            execution_time_ms=int((time.time() - start_time) * 1000)
        )

