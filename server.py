#!/usr/bin/env python
import os
import asyncio
import logging
import json
import time
import snowflake.connector
from dotenv import load_dotenv
import mcp.server.stdio
from mcp.server import Server
from mcp.types import Tool, TextContent
from typing import Optional, Any, Dict

# 配置日志 / Configure logging
logging.basicConfig(
    level=logging.DEBUG, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("snowflake_server")

load_dotenv()


class SnowflakeConnection:
    """
    Snowflake数据库连接管理类
    Snowflake database connection management class
    """

    def __init__(self):
        # 初始化配置信息 / Initialize configuration
        self.config = {
            "user": os.getenv("SNOWFLAKE_USER"),
            "password": os.getenv("SNOWFLAKE_PASSWORD"),
            "account": os.getenv("SNOWFLAKE_ACCOUNT"),
            "database": "ATHENAHEALTH.ATHENAONE",  # os.getenv("SNOWFLAKE_DATABASE"),
            "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
            "role": "PUBLIC",
            "schema": "ATHENAONE",
        }

        # Validate that all required config is present
        missing_config = [k for k, v in self.config.items() if not v]
        if missing_config:
            raise ValueError(
                f"Missing required environment variables: {missing_config}"
            )

        self.conn: Optional[snowflake.connector.SnowflakeConnection] = None
        logger.info(
            f"Initialized with config (excluding password): {json.dumps({k:v for k,v in self.config.items() if k != 'password'})}"
        )

    def ensure_connection(self) -> snowflake.connector.SnowflakeConnection:
        """
        确保数据库连接可用，如果连接不存在或已断开则重新建立连接
        Ensure database connection is available, create new connection if it doesn't exist or is disconnected
        """
        try:
            # 检查连接是否需要重新建立 / Check if connection needs to be re-established
            if self.conn is None:
                logger.info("Creating new Snowflake connection...")
                self.conn = snowflake.connector.connect(
                    **self.config,
                    client_session_keep_alive=True,
                    network_timeout=15,
                    login_timeout=15,
                )
                self.conn.cursor().execute("ALTER SESSION SET TIMEZONE = 'UTC'")
                logger.info("New connection established and configured")

            # 测试连接是否有效 / Test if connection is valid
            try:
                self.conn.cursor().execute("SELECT 1")
            except:
                logger.info("Connection lost, reconnecting...")
                self.conn = None
                return self.ensure_connection()

            return self.conn
        except Exception as e:
            logger.error(f"Connection error: {str(e)}")
            raise

    def _serialize_value(self, value: Any) -> Any:
        """
        Safely serialize values for JSON conversion
        """
        if value is None:
            return None
        elif isinstance(value, (str, int, float, bool)):
            return value
        elif hasattr(value, "isoformat"):  # datetime objects
            return value.isoformat()
        else:
            return str(value)

    def execute_query(self, query: str) -> Dict[str, Any]:
        """
        执行SQL查询并返回结果
        Execute SQL query and return results

        Args:
            query (str): SQL查询语句 / SQL query statement

        Returns:
            Dict[str, Any]: 查询结果字典 / Dictionary of query results
        """
        start_time = time.time()
        logger.info(
            f"Executing query: {query[:200]}..."
        )  # 只记录前200个字符 / Log only first 200 characters

        try:
            conn = self.ensure_connection()
            with conn.cursor() as cursor:
                # 对于写操作使用事务 / Use transaction for write operations
                if any(
                    query.strip().upper().startswith(word)
                    for word in [
                        "INSERT",
                        "UPDATE",
                        "DELETE",
                        "CREATE",
                        "DROP",
                        "ALTER",
                    ]
                ):
                    cursor.execute("BEGIN")
                    try:
                        cursor.execute(query)
                        conn.commit()
                        execution_time = time.time() - start_time
                        logger.info(f"Write query executed in {execution_time:.2f}s")
                        return {
                            "success": True,
                            "affected_rows": cursor.rowcount,
                            "execution_time": execution_time,
                            "query_type": "write",
                        }
                    except Exception as e:
                        conn.rollback()
                        raise
                else:
                    # 读操作 / Read operations
                    cursor.execute(query)
                    execution_time = time.time() - start_time

                    if cursor.description:
                        columns = [col[0] for col in cursor.description]
                        rows = cursor.fetchall()

                        # Safely serialize all values
                        serialized_rows = []
                        for row in rows:
                            serialized_row = {}
                            for col, value in zip(columns, row):
                                serialized_row[col] = self._serialize_value(value)
                            serialized_rows.append(serialized_row)

                        logger.info(
                            f"Read query returned {len(serialized_rows)} rows in {execution_time:.2f}s"
                        )
                        return {
                            "success": True,
                            "rows": serialized_rows,
                            "row_count": len(serialized_rows),
                            "columns": columns,
                            "execution_time": execution_time,
                            "query_type": "read",
                        }
                    else:
                        return {
                            "success": True,
                            "rows": [],
                            "row_count": 0,
                            "columns": [],
                            "execution_time": execution_time,
                            "query_type": "read",
                        }

        except snowflake.connector.errors.ProgrammingError as e:
            error_msg = f"SQL Error: {str(e)}"
            logger.error(error_msg)
            logger.error(f"Error Code: {getattr(e, 'errno', 'unknown')}")
            return {
                "success": False,
                "error": error_msg,
                "error_type": "ProgrammingError",
                "error_code": getattr(e, "errno", "unknown"),
            }
        except Exception as e:
            error_msg = f"Query error: {str(e)}"
            logger.error(error_msg)
            logger.error(f"Error type: {type(e).__name__}")
            return {
                "success": False,
                "error": error_msg,
                "error_type": type(e).__name__,
            }

    def close(self):
        """
        关闭数据库连接
        Close database connection
        """
        if self.conn:
            try:
                self.conn.close()
                logger.info("Connection closed")
            except Exception as e:
                logger.error(f"Error closing connection: {str(e)}")
            finally:
                self.conn = None


# Create the server instance
server = Server("snowflake-server")
db = SnowflakeConnection()


@server.list_tools()
async def handle_list_tools() -> list[Tool]:
    """
    返回可用工具列表
    Return list of available tools
    """
    return [
        Tool(
            name="execute_query",
            description="Execute a SQL query on Snowflake",
            inputSchema={
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "SQL query to execute"}
                },
                "required": ["query"],
            },
        )
    ]


@server.call_tool()
async def handle_call_tool(name: str, arguments: dict) -> list[TextContent]:
    """
    处理工具调用请求
    Handle tool call requests

    Args:
        name (str): 工具名称 / Tool name
        arguments (dict): 工具参数 / Tool arguments

    Returns:
        list[TextContent]: 执行结果 / Execution results
    """
    if name == "execute_query":
        try:
            # Validate arguments
            if not arguments or "query" not in arguments:
                return [
                    TextContent(type="text", text="Error: Missing 'query' parameter")
                ]

            query = arguments["query"]
            if not query or not isinstance(query, str):
                return [
                    TextContent(
                        type="text", text="Error: Query must be a non-empty string"
                    )
                ]

            result = db.execute_query(query)

            # Format the result as a readable string
            if result["success"]:
                if result["query_type"] == "write":
                    text = f"Query executed successfully!\n"
                    text += f"Affected rows: {result['affected_rows']}\n"
                    text += f"Execution time: {result['execution_time']:.2f}s"
                else:
                    text = f"Query executed successfully!\n"
                    text += f"Rows returned: {result['row_count']}\n"
                    text += f"Execution time: {result['execution_time']:.2f}s\n\n"

                    if result["row_count"] > 0:
                        # Format results as a table
                        text += "Results:\n"
                        text += json.dumps(result["rows"], indent=2)
                    else:
                        text += "No rows returned."
            else:
                text = f"Query failed!\n"
                text += f"Error: {result['error']}\n"
                text += f"Error type: {result['error_type']}"

            return [TextContent(type="text", text=text)]

        except Exception as e:
            error_message = f"Unexpected error executing query: {str(e)}"
            logger.error(error_message, exc_info=True)
            return [TextContent(type="text", text=error_message)]
    else:
        return [TextContent(type="text", text=f"Unknown tool: {name}")]


async def main():
    """
    主函数，启动服务器并处理请求
    Main function, starts server and handles requests
    """
    try:
        # Check connection on startup
        logger.info("Testing Snowflake connection...")
        db.ensure_connection()
        logger.info("Snowflake connection successful")

        logger.info("Starting MCP server...")
        async with mcp.server.stdio.stdio_server() as (read_stream, write_stream):
            await server.run(
                read_stream, write_stream, server.create_initialization_options()
            )
    except Exception as e:
        logger.critical(f"Server failed: {str(e)}", exc_info=True)
        raise
    finally:
        logger.info("Server shutting down")
        db.close()


if __name__ == "__main__":
    asyncio.run(main())
