# Hadoop 集群 MCP Server

通过 MCP（Model Context Protocol）让 Claude 通过 SSH 连接你的 Hadoop 集群，用自然语言管理 HDFS、YARN、Kafka、Flink、Zookeeper 等组件。

## 功能

- 📂 **HDFS** — ls、du、cat、stat
- 🧶 **YARN** — 查看/杀死应用、查看日志、集群指标、节点状态
- 📨 **Kafka** — Topic 列表、消费者组、Lag 监控
- 🌊 **Flink** — 列出 YARN 上运行的 Flink 任务
- 🐘 **Zookeeper** — 节点状态（leader/follower）
- 🖥️ **节点运维** — jps、CPU/内存/磁盘、读文件、查日志
- 🔧 **通用** — 在任意节点执行任意 Shell 命令

## 快速开始

### 1. 安装依赖

```bash
pip install -r requirements.txt
```

### 2. 配置集群

```bash
cp config.example.yaml config.yaml
```

编辑 `config.yaml`，填入你的集群信息（主机名、IP、凭据）。

> ⚠️ **`config.yaml` 包含凭据，已被 .gitignore 忽略，请勿提交。**

### 3. 添加到 Claude Desktop

在 Claude Desktop 的 MCP 配置文件（`claude_desktop_config.json`）中添加：

```json
{
  "mcpServers": {
    "cluster": {
      "command": "python",
      "args": ["path/to/server.py"]
    }
  }
}
```

### 4. 开始使用

对 Claude 说：
- "查看 /data 下的 HDFS 使用情况"
- "列出正在运行的 YARN 应用"
- "查看消费者组 my-consumer 的 Kafka Lag"
- "worker3 的 CPU 和内存使用情况"
- "杀掉 YARN 应用 application_1234567890_0001"

## 配置说明

### `config.yaml` 结构

```yaml
default_node: "master"              # 默认执行节点
kafka_bootstrap: "broker1:9092"     # Kafka bootstrap 地址
yarn_rm_host: "master"              # YARN ResourceManager 主机

clusters:
  - name: "production"
    nodes:
      - name: master                # 节点名称（命令中使用）
        host: "192.168.1.10"        # IP 或主机名
        user: "hadoop"              # SSH 用户
        password: "xxx"             # 方式一：密码认证
        # key_file: "~/.ssh/id_rsa" # 方式二：SSH 密钥（推荐）
        # port: 22                  # SSH 端口（默认 22）
```

### 认证方式

支持两种方式：
- **密码认证**：设置 `password` 字段
- **SSH 密钥**：设置 `key_file` 字段（生产环境推荐）

### 环境变量

可通过环境变量指定配置文件路径：

```bash
export CLUSTER_MCP_CONFIG=/path/to/my-config.yaml
python server.py
```

## 可用工具

| 工具 | 说明 |
|------|------|
| `exec_command` | 在节点上执行任意 Shell 命令 |
| `hdfs_ls` | 列出 HDFS 目录内容 |
| `hdfs_du` | 查看 HDFS 空间占用 |
| `hdfs_cat` | 查看 HDFS 文件内容（限制大小） |
| `hdfs_stat` | 查看 HDFS 文件/目录元信息 |
| `yarn_apps` | 按状态列出 YARN 应用 |
| `yarn_app_detail` | 查看应用详情 |
| `yarn_app_log` | 获取应用日志 |
| `yarn_cluster_metrics` | YARN 集群资源概览 |
| `yarn_nodes` | 列出所有 YARN 节点 |
| `yarn_kill_app` | 杀死 YARN 应用 |
| `kafka_topics` | 列出 Kafka Topic |
| `kafka_topic_detail` | 查看 Topic 分区和副本 |
| `kafka_consumer_groups` | 列出消费者组 |
| `kafka_consumer_lag` | 查看消费者组 Lag |
| `service_status` | 查看 Java 进程（jps） |
| `node_resources` | 查看 CPU、内存、磁盘使用情况 |
| `cluster_overview` | HDFS + YARN 概览 |
| `flink_jobs` | 列出 YARN 上的 Flink 任务 |
| `zk_status` | 查看 Zookeeper 状态 |
| `read_file` | 读取节点上的文件 |
| `tail_log` | 查看日志文件末尾 |

## 安全说明

- `config.yaml` 已在 `.gitignore` 中，凭据不会被提交
- 生产环境建议使用 SSH 密钥认证
- `exec_command` 可执行任意命令，在共享环境中请谨慎使用
- 建议限制 SSH 用户的权限到最小必要范围

## License

MIT
