# Huey 分布式任务执行监控与资源限制机制

## 概述

为 Huey 添加了一套完整的分布式任务执行监控与资源限制机制，实时追踪各 worker 节点的资源使用情况，并基于监控数据实现任务资源限制与动态调度功能。

## 功能特性

### 1. 节点资源监控模块

- **资源采集**：定期收集 CPU 使用率、内存占用、网络 IO、磁盘 IO 等指标（默认每 5 秒采集一次）
- **数据聚合**：实现资源数据本地缓存与定期聚合（默认每 30 秒聚合一次）
- **阈值告警**：支持资源阈值配置，超出阈值时触发告警
- **健康评估**：基于资源使用率自动标记节点状态（"过载"、"正常"、"空闲"）

### 2. 任务资源限制模块

- **任务级配置**：为每个任务添加可配置的资源限制参数（CPU 核心数上限、内存使用上限、执行时间上限）
- **处理机制**：实现任务级资源限制时的处理机制（暂停执行、降级处理、转移执行）
- **预设模板**：支持按任务类型预设资源模板（IO 密集型、CPU 密集型、轻量级）
- **资源预检查**：实现任务执行前的资源预检查，避免将高资源需求任务分配给过载节点

### 3. 动态调度优化模块

- **智能分配**：基于节点资源状态实现任务智能分配算法，优先将任务分配给资源充足的节点
- **任务迁移**：支持将长时间运行在过载节点上的任务迁移到空闲节点
- **优先级调度**：支持任务优先级与资源需求的关联调度（高优先级任务可抢占低优先级任务的资源）
- **调度日志**：实现调度决策日志记录，便于问题追踪与策略优化

### 4. 监控与告警接口

- **HTTP 接口**：提供 HTTP 接口暴露节点资源数据与任务执行状态
- **Prometheus 支持**：支持 Prometheus 格式的指标暴露
- **告警机制**：实现资源阈值告警机制，支持邮件、Slack 等告警渠道配置
- **统计 API**：提供任务资源使用统计 API（按任务类型、时间段等维度）
- **数据持久化**：支持监控数据持久化存储（InfluxDB、Prometheus 集成）

## 集成要求

- 与现有 worker 模型（process、thread、greenlet）兼容，不改变原有任务执行逻辑
- 资源监控模块默认关闭，可通过配置启用
- 新增配置参数通过 Huey 实例初始化传入，支持动态修改
- 监控数据采集对 worker 性能影响控制在 5% 以内

## 配置选项

### 全局配置

| 参数 | 类型 | 默认值 | 描述 |
|------|------|--------|------|
| `enable_monitoring` | bool | False | 是否启用资源监控 |
| `resource_collection_interval` | int | 5 | 资源采集间隔（秒） |
| `resource_aggregation_interval` | int | 30 | 资源数据聚合间隔（秒） |
| `resource_thresholds` | dict | 见下文 | 资源阈值配置 |
| `monitoring_api_host` | str | '0.0.0.0' | 监控 API 监听地址 |
| `monitoring_api_port` | int | 8080 | 监控 API 监听端口 |
| `monitoring_api_username` | str | None | 监控 API 用户名（可选） |
| `monitoring_api_password` | str | None | 监控 API 密码（可选） |
| `monitoring_persistence` | MonitoringDataPersistence | None | 监控数据持久化配置 |
| `enable_dynamic_scheduling` | bool | False | 是否启用动态调度 |
| `task_resource_manager` | TaskResourceManager | None | 任务资源管理器（可选） |

### 资源阈值配置（默认值）

```python
{
    'cpu': 80,      # CPU 使用率阈值（百分比）
    'memory': 90,   # 内存使用率阈值（百分比）
    'disk': 90,     # 磁盘使用率阈值（百分比）
    'network': 1000 # 网络 IO 阈值（MB/s）
}
```

### 任务级配置

| 参数 | 类型 | 描述 |
|------|------|------|
| `cpu_limit` | int | CPU 核心数上限 |
| `memory_limit` | int | 内存使用上限（字节） |
| `io_limit` | int | IO 带宽上限（字节/秒） |
| `execution_time_limit` | int | 执行时间上限（秒） |
| `resource_template` | str | 资源模板名称（'io_intensive'、'cpu_intensive'、'lightweight'） |

## 使用示例

### 1. 初始化 Huey 实例

```python
from huey import RedisHuey
from huey.monitoring_api import MonitoringDataPersistence

# 初始化监控数据持久化（可选）
persistence = MonitoringDataPersistence(
    backend='influxdb',
    host='localhost',
    port=8086,
    database='huey_monitoring'
)

# 初始化 Huey 实例
huey = RedisHuey(
    'my_app',
    host='localhost',
    port=6379,
    db=0,
    
    # 启用监控
    enable_monitoring=True,
    resource_collection_interval=5,
    resource_aggregation_interval=30,
    
    # 监控 API 配置
    monitoring_api_host='0.0.0.0',
    monitoring_api_port=8080,
    monitoring_api_username='admin',
    monitoring_api_password='password',
    
    # 监控数据持久化
    monitoring_persistence=persistence,
    
    # 启用动态调度
    enable_dynamic_scheduling=True,
)
```

### 2. 定义任务

```python
# 使用预设资源模板
@huey.task(resource_template='cpu_intensive')
def cpu_heavy_task():
    # CPU 密集型任务逻辑
    pass

# 使用自定义资源限制
@huey.task(
    cpu_limit=2,
    memory_limit=512*1024*1024,  # 512MB
    execution_time_limit=60
)
def custom_resource_task():
    # 任务逻辑
    pass
```

### 3. 配置告警

```python
def on_resource_alert(alert_data):
    """资源告警回调函数"""
    print(f"资源告警: {alert_data}")
    # 这里可以添加邮件、Slack等告警渠道的集成

# 注册告警回调
if huey.enable_monitoring and huey.resource_monitor:
    huey.resource_monitor.add_alert_callback(on_resource_alert)
```

## 监控 API 接口

### 健康检查

```
GET /health
```

返回节点健康状态：

```json
{
    "status": "healthy",
    "timestamp": "2024-01-01T00:00:00Z",
    "node_id": "node-123456"
}
```

### 资源数据

```
GET /resources
```

返回节点资源使用情况：

```json
{
    "timestamp": "2024-01-01T00:00:00Z",
    "cpu_usage": 45.2,
    "memory_usage": 67.8,
    "disk_usage": 34.5,
    "network_io": {
        "bytes_sent": 1024000,
        "bytes_recv": 2048000
    },
    "disk_io": {
        "read_bytes": 512000,
        "write_bytes": 1024000
    }
}
```

### 节点状态

```
GET /nodes
```

返回所有节点状态：

```json
{
    "nodes": [
        {
            "node_id": "node-123456",
            "status": "normal",
            "cpu_usage": 45.2,
            "memory_usage": 67.8,
            "task_count": 5
        }
    ]
}
```

### 调度日志

```
GET /scheduler/logs
```

返回调度决策日志：

```json
{
    "logs": [
        {
            "timestamp": "2024-01-01T00:00:00Z",
            "action": "task_assigned",
            "task_id": "task-789012",
            "node_id": "node-123456",
            "reason": "resource_available"
        }
    ]
}
```

### Prometheus 指标

```
GET /metrics
```

返回 Prometheus 格式的指标：

```
# HELP huey_cpu_usage CPU 使用率
# TYPE huey_cpu_usage gauge
huey_cpu_usage{node_id="node-123456"} 45.2

# HELP huey_memory_usage 内存使用率
# TYPE huey_memory_usage gauge
huey_memory_usage{node_id="node-123456"} 67.8

# HELP huey_task_count 任务数量
# TYPE huey_task_count gauge
huey_task_count{node_id="node-123456",status="pending"} 3
huey_task_count{node_id="node-123456",status="running"} 2
```

## 资源模板

### IO 密集型模板（'io_intensive'）

```python
{
    'cpu_limit': 1,
    'memory_limit': 256*1024*1024,  # 256MB
    'io_limit': 100*1024*1024,       # 100MB/s
    'execution_time_limit': 300      # 5分钟
}
```

### CPU 密集型模板（'cpu_intensive'）

```python
{
    'cpu_limit': 4,
    'memory_limit': 1024*1024*1024,  # 1GB
    'io_limit': 10*1024*1024,        # 10MB/s
    'execution_time_limit': 600       # 10分钟
}
```

### 轻量级模板（'lightweight'）

```python
{
    'cpu_limit': 1,
    'memory_limit': 64*1024*1024,    # 64MB
    'io_limit': 1*1024*1024,         # 1MB/s
    'execution_time_limit': 60        # 1分钟
}
```

## 兼容性

- Huey 2.5.4 及以上版本
- 支持所有现有存储后端（Redis、Sqlite、File、Memory 等）
- 支持 Linux、macOS、Windows 主流操作系统
- 不影响现有任务队列的核心功能与性能

## 性能影响

- 资源监控采集对 worker 性能影响控制在 5% 以内
- 监控数据聚合和分析在单独的线程中执行，不影响任务执行
- 动态调度算法经过优化，调度决策时间在毫秒级

## 故障排除

### 监控 API 无法访问

1. 检查 `monitoring_api_host` 和 `monitoring_api_port` 配置
2. 确认端口没有被其他服务占用
3. 检查防火墙设置

### 资源数据不更新

1. 确认 `enable_monitoring` 已设置为 True
2. 检查资源采集间隔配置
3. 查看日志文件中的错误信息

### 任务资源限制不生效

1. 确认任务已正确配置资源限制参数
2. 检查 `enable_dynamic_scheduling` 已设置为 True
3. 查看任务执行日志

## 开发与贡献

### 目录结构

```
huey/
├── monitoring.py          # 节点资源监控模块
├── scheduler.py           # 动态调度优化模块
├── monitoring_api.py      # 监控与告警接口模块
└── examples/
    └── monitoring_example.py  # 使用示例
```

### 测试

```bash
# 运行单元测试
python -m pytest tests/

# 运行集成测试
python -m pytest tests/test_monitoring.py
```

## 许可证

MIT License