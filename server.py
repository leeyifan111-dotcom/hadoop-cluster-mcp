"""
Hadoop Cluster MCP Server
Manage Hadoop ecosystem components (HDFS, YARN, Kafka, Hive, Flink, Spark, etc.)
via SSH through Claude's MCP protocol.

Quick Start:
1. Copy config.example.yaml to config.yaml
2. Fill in your cluster node details
3. Run: python server.py
"""

import os
import yaml
import anyio
import paramiko
from mcp.server.fastmcp import FastMCP

# ---- Load Configuration ----
CONFIG_PATH = os.environ.get("CLUSTER_MCP_CONFIG", "config.yaml")


def _load_config(path: str) -> dict:
    """Load cluster configuration from YAML file."""
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"Config file not found: {path}\n"
            f"Copy config.example.yaml to config.yaml and fill in your cluster details."
        )
    with open(path, "r") as f:
        return yaml.safe_load(f)


_config = _load_config(CONFIG_PATH)
NODES = {}
for cluster in _config.get("clusters", []):
    for node in cluster.get("nodes", []):
        NODES[node["name"]] = {
            "host": node["host"],
            "port": node.get("port", 22),
            "user": node["user"],
            "password": node.get("password"),
            "key_file": node.get("key_file"),
        }

DEFAULT_NODE = _config.get("default_node", list(NODES.keys())[0] if NODES else "master")
KAFKA_BOOTSTRAP = _config.get("kafka_bootstrap", "localhost:9092")
YARN_RM_HOST = _config.get("yarn_rm_host", "localhost")

# ---- MCP Server ----
mcp = FastMCP(
    "cluster",
    instructions=(
        "Hadoop cluster management server. Connects to Linux nodes via SSH "
        "to execute cluster management commands. "
        "Supports HDFS, YARN, Kafka, Hive, Flink, Spark, Doris, and more. "
        f"Default node: {DEFAULT_NODE}. "
        f"Available nodes: {', '.join(NODES.keys())}."
    ),
)


def _ssh_exec_sync(cmd: str, node: str, timeout: int) -> tuple[str, str]:
    """Synchronous SSH execution, called in thread pool."""
    cfg = NODES.get(node)
    if not cfg:
        raise ValueError(f"Unknown node: {node}. Available: {', '.join(NODES.keys())}")

    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    connect_kwargs = {
        "hostname": cfg["host"],
        "port": cfg["port"],
        "username": cfg["user"],
        "timeout": 10,
    }
    if cfg.get("key_file"):
        connect_kwargs["key_filename"] = cfg["key_file"]
    elif cfg.get("password"):
        connect_kwargs["password"] = cfg["password"]

    client.connect(**connect_kwargs)
    try:
        full_cmd = f"source /etc/profile 2>/dev/null; {cmd}"
        _, stdout, stderr = client.exec_command(full_cmd, timeout=timeout)
        out = stdout.read().decode("utf-8", errors="replace")
        err = stderr.read().decode("utf-8", errors="replace")
        return out, err
    finally:
        client.close()


async def _ssh_exec(cmd: str, node: str = None, timeout: int = 30) -> tuple[str, str]:
    """Async SSH execution: runs blocking SSH in thread pool."""
    node = (node or DEFAULT_NODE).lower()
    if node not in NODES:
        raise ValueError(f"Unknown node: {node}. Available: {', '.join(NODES.keys())}")
    return await anyio.to_thread.run_sync(
        lambda: _ssh_exec_sync(cmd, node, timeout),
        cancellable=True,
    )


def _format_output(out: str, err: str, max_lines: int = 200) -> str:
    """Format command output, truncate if too long."""
    lines = out.strip().split("\n") if out.strip() else []
    result = ""
    if lines:
        if len(lines) > max_lines:
            result += "\n".join(lines[:max_lines])
            result += f"\n\n... ({len(lines)} lines total, showing first {max_lines})"
        else:
            result += "\n".join(lines)
    if err and err.strip():
        err_lines = [
            l
            for l in err.strip().split("\n")
            if not l.startswith("SLF4J:")
            and "log4j" not in l.lower()
            and "YARN_PID_DIR has been replaced" not in l
            and "WARN util.NativeCodeLoader" not in l
        ]
        if err_lines:
            result += f"\n[STDERR]\n" + "\n".join(err_lines)
    return result or "(no output)"


# ============================================================
# General Command Execution
# ============================================================


@mcp.tool()
async def exec_command(command: str, node: str = None, timeout: int = 30) -> str:
    """Execute a shell command on a cluster node.

    Args:
        command: Shell command, e.g. hdfs dfs -ls /, yarn application -list.
        node: Target node. Defaults to the configured default node.
        timeout: Timeout in seconds, default 30.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(command, node, timeout)
        return f"[{node}] $ {command}\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] Execution failed: {e}"


# ============================================================
# HDFS Operations
# ============================================================


@mcp.tool()
async def hdfs_ls(path: str = "/", node: str = None) -> str:
    """List HDFS directory contents.

    Args:
        path: HDFS path, default /.
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(f"hdfs dfs -ls {path}", node)
        return f"HDFS ls {path}:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] hdfs_ls failed: {e}"


@mcp.tool()
async def hdfs_du(path: str = "/", human_readable: bool = True, node: str = None) -> str:
    """Check HDFS directory space usage.

    Args:
        path: HDFS path.
        human_readable: Human-readable format, default True.
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        flag = "-h" if human_readable else ""
        out, err = await _ssh_exec(f"hdfs dfs -du -s {flag} {path}/*", node)
        return f"HDFS du {path}:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] hdfs_du failed: {e}"


@mcp.tool()
async def hdfs_cat(path: str, max_kb: int = 64, node: str = None) -> str:
    """View HDFS file content (size-limited to prevent large output).

    Args:
        path: HDFS file path.
        max_kb: Max KB to read, default 64KB.
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(
            f"hdfs dfs -cat {path} | head -c {max_kb * 1024}", node, timeout=15
        )
        return f"HDFS cat {path}:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] hdfs_cat failed: {e}"


@mcp.tool()
async def hdfs_stat(path: str, node: str = None) -> str:
    """View HDFS file/directory metadata (size, replication, modification time).

    Args:
        path: HDFS path.
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(f'hdfs dfs -stat "%F %u:%g %b %y %n" {path}', node)
        return f"HDFS stat {path}:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] hdfs_stat failed: {e}"


# ============================================================
# YARN Operations
# ============================================================


@mcp.tool()
async def yarn_apps(
    state: str = "RUNNING",
    app_type: str = None,
    limit: int = 20,
    node: str = None,
) -> str:
    """List YARN applications.

    Args:
        state: State filter: RUNNING, ACCEPTED, FINISHED, FAILED, KILLED. Default RUNNING.
        app_type: Application type filter: SPARK, MAPREDUCE, FLINK. Optional.
        limit: Max entries to display, default 20.
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        cmd = f"yarn application -list -appStates {state}"
        if app_type:
            cmd += f" -appTypes {app_type}"
        out, err = await _ssh_exec(cmd, node, timeout=15)
        lines = out.strip().split("\n") if out.strip() else []
        if len(lines) > limit + 2:
            lines = lines[: limit + 2] + [f"... ({len(lines) - 2} total, showing first {limit})"]
        return f"YARN Applications ({state}):\n\n" + "\n".join(lines)
    except Exception as e:
        return f"[{node}] yarn_apps failed: {e}"


@mcp.tool()
async def yarn_app_detail(app_id: str, node: str = None) -> str:
    """View YARN application details.

    Args:
        app_id: Application ID, e.g. application_1234567890_0001.
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(f"yarn application -status {app_id}", node, timeout=15)
        return f"YARN App {app_id}:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] yarn_app_detail failed: {e}"


@mcp.tool()
async def yarn_app_log(app_id: str, max_lines: int = 100, node: str = None) -> str:
    """Get YARN application logs (truncated output).

    Args:
        app_id: Application ID.
        max_lines: Max lines, default 100.
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(
            f"yarn logs -applicationId {app_id} 2>/dev/null | tail -n {max_lines}",
            node,
            timeout=30,
        )
        return f"YARN Logs {app_id} (last {max_lines} lines):\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] yarn_app_log failed: {e}"


@mcp.tool()
async def yarn_cluster_metrics(node: str = None) -> str:
    """View YARN cluster resource overview (memory, CPU, node count).

    Args:
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(
            f"curl -s http://{YARN_RM_HOST}:8088/ws/v1/cluster/metrics 2>/dev/null | python3 -m json.tool",
            node,
            timeout=10,
        )
        return f"YARN Cluster Metrics:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] yarn_cluster_metrics failed: {e}"


@mcp.tool()
async def yarn_nodes(node: str = None) -> str:
    """List all YARN cluster nodes and their status.

    Args:
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec("yarn node -list -all", node, timeout=10)
        return f"YARN Nodes:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] yarn_nodes failed: {e}"


@mcp.tool()
async def yarn_kill_app(app_id: str, node: str = None) -> str:
    """Kill a YARN application (destructive — confirm before use).

    Args:
        app_id: Application ID.
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(f"yarn application -kill {app_id}", node, timeout=15)
        return f"YARN Kill {app_id}:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] yarn_kill_app failed: {e}"


# ============================================================
# Kafka Operations
# ============================================================


@mcp.tool()
async def kafka_topics(node: str = None) -> str:
    """List all Kafka topics.

    Args:
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(
            f"kafka-topics.sh --bootstrap-server {KAFKA_BOOTSTRAP} --list",
            node,
            timeout=15,
        )
        return f"Kafka Topics:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] kafka_topics failed: {e}"


@mcp.tool()
async def kafka_topic_detail(topic: str, node: str = None) -> str:
    """View Kafka topic details (partitions, replicas, etc.).

    Args:
        topic: Topic name.
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(
            f"kafka-topics.sh --bootstrap-server {KAFKA_BOOTSTRAP} --describe --topic {topic}",
            node,
            timeout=15,
        )
        return f"Kafka Topic [{topic}]:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] kafka_topic_detail failed: {e}"


@mcp.tool()
async def kafka_consumer_groups(node: str = None) -> str:
    """List all Kafka consumer groups.

    Args:
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(
            f"kafka-consumer-groups.sh --bootstrap-server {KAFKA_BOOTSTRAP} --list",
            node,
            timeout=15,
        )
        return f"Kafka Consumer Groups:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] kafka_consumer_groups failed: {e}"


@mcp.tool()
async def kafka_consumer_lag(group: str, node: str = None) -> str:
    """View Kafka consumer group lag.

    Args:
        group: Consumer group name.
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(
            f"kafka-consumer-groups.sh --bootstrap-server {KAFKA_BOOTSTRAP} --describe --group {group}",
            node,
            timeout=15,
        )
        return f"Kafka Consumer Lag [{group}]:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] kafka_consumer_lag failed: {e}"


# ============================================================
# Cluster Service Status
# ============================================================


@mcp.tool()
async def service_status(node: str = None) -> str:
    """View Java service processes (jps) on a node.

    Args:
        node: Target node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec("jps -l", node, timeout=10)
        return f"[{node}] Java Processes:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] service_status failed: {e}"


@mcp.tool()
async def node_resources(node: str = None) -> str:
    """View node resource usage (CPU, memory, disk).

    Args:
        node: Target node.
    """
    node = node or DEFAULT_NODE
    try:
        cmd = (
            "echo '=== CPU ===' && top -bn1 | head -5 && "
            "echo '\\n=== Memory ===' && free -h && "
            "echo '\\n=== Disk ===' && df -h | grep -v tmpfs"
        )
        out, err = await _ssh_exec(cmd, node, timeout=10)
        return f"[{node}] Resources:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] node_resources failed: {e}"


@mcp.tool()
async def cluster_overview(node: str = None) -> str:
    """Cluster overview: HDFS status + YARN resources.

    Args:
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        cmd = (
            "echo '=== HDFS Report ===' && hdfs dfsadmin -report 2>/dev/null | head -30 && "
            "echo '\\n=== YARN Nodes ===' && yarn node -list 2>/dev/null | head -20"
        )
        out, err = await _ssh_exec(cmd, node, timeout=20)
        return f"Cluster Overview:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] cluster_overview failed: {e}"


# ============================================================
# Flink Operations (via YARN)
# ============================================================


@mcp.tool()
async def flink_jobs(node: str = None) -> str:
    """List Flink jobs running on YARN.

    Args:
        node: Execution node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(
            "yarn application -list -appStates RUNNING -appTypes Apache Flink",
            node,
            timeout=15,
        )
        return f"Flink Jobs (YARN):\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] flink_jobs failed: {e}"


# ============================================================
# Zookeeper Operations
# ============================================================


@mcp.tool()
async def zk_status(zk_host: str = "localhost", node: str = None) -> str:
    """Check Zookeeper node status (leader/follower).

    Args:
        zk_host: Zookeeper host to query.
        node: Node to run the command from.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(
            f"echo stat | nc {zk_host} 2181 2>/dev/null | head -20",
            node,
            timeout=10,
        )
        return f"Zookeeper [{zk_host}]:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"zk_status failed: {e}"


# ============================================================
# File Operations (Linux local)
# ============================================================


@mcp.tool()
async def read_file(path: str, max_lines: int = 100, node: str = None) -> str:
    """Read a local file on a cluster node.

    Args:
        path: File path.
        max_lines: Max lines to read, default 100.
        node: Target node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(f"head -n {max_lines} {path}", node, timeout=10)
        return f"[{node}] {path}:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] read_file failed: {e}"


@mcp.tool()
async def tail_log(path: str, lines: int = 50, node: str = None) -> str:
    """View the tail of a log file.

    Args:
        path: Log file path.
        lines: Number of tail lines, default 50.
        node: Target node.
    """
    node = node or DEFAULT_NODE
    try:
        out, err = await _ssh_exec(f"tail -n {lines} {path}", node, timeout=10)
        return f"[{node}] tail {path}:\n\n{_format_output(out, err)}"
    except Exception as e:
        return f"[{node}] tail_log failed: {e}"


if __name__ == "__main__":
    mcp.run(transport="stdio")
