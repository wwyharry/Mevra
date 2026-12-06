"""Local stdio Model Context Protocol (MCP) server for AgentMemory.

Zero external MCP SDK dependencies; speaks standard JSON-RPC 2.0 over stdin/stdout
and exposes 5 governed memory tools backed by `AgentMemoryClient`.
"""

from agent_memory.mcp.server import MCP_PROTOCOL_VERSION, MCP_TOOLS, StdioMCPServer

__all__ = ["MCP_PROTOCOL_VERSION", "MCP_TOOLS", "StdioMCPServer"]
