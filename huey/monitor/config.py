import os


class MonitorConfig:
    """监控配置类，统一管理所有监控和资源限制相关的配置参数"""

    def __init__(self, huey_instance=None, **kwargs):
        # 全局配置
        self.enabled = kwargs.get('monitor_enabled', False)
        self.collect_interval = kwargs.get('monitor_collect_interval', 5)  # 资源采集间隔（秒）
        self.aggregate_interval = kwargs.get('monitor_aggregate_interval', 30)  # 数据聚合间隔（秒）
        self.data_retention_time = kwargs.get('monitor_data_retention_time', 3600)  # 数据保留时间（秒）
        
        # 资源阈值配置
        self.cpu_threshold = kwargs.get('monitor_cpu_threshold', 80)  # CPU 使用率阈值（百分比）
        self.memory_threshold = kwargs.get('monitor_memory_threshold', 90)  # 内存使用率阈值（百分比）
        self.disk_threshold = kwargs.get('monitor_disk_threshold', 95)  # 磁盘使用率阈值（百分比）
        
        # 节点配置
        self.node_id = kwargs.get('monitor_node_id', self._generate_node_id())
        self.max_concurrency = kwargs.get('monitor_max_concurrency', 10)  # 节点最大任务并发数
        
        # 任务级默认配置
        self.default_cpu_limit = kwargs.get('monitor_default_cpu_limit', 0)  # 默认 CPU 核心数限制（0 表示无限制）
        self.default_memory_limit = kwargs.get('monitor_default_memory_limit', 0)  # 默认内存限制（MB，0 表示无限制）
        self.default_execution_time_limit = kwargs.get('monitor_default_execution_time_limit', 0)  # 默认执行时间限制（秒，0 表示无限制）
        
        # 告警配置
        self.alert_enabled = kwargs.get('monitor_alert_enabled', False)
        self.alert_channels = kwargs.get('monitor_alert_channels', [])  # 告警渠道：email, slack, webhook 等
        self.alert_email_config = kwargs.get('monitor_alert_email_config', {})
        self.alert_slack_config = kwargs.get('monitor_alert_slack_config', {})
        
        # API 配置
        self.api_enabled = kwargs.get('monitor_api_enabled', True)
        self.api_host = kwargs.get('monitor_api_host', '0.0.0.0')
        self.api_port = kwargs.get('monitor_api_port', 8080)
        
        # 持久化配置
        self.persistence_enabled = kwargs.get('monitor_persistence_enabled', False)
        self.persistence_type = kwargs.get('monitor_persistence_type', 'prometheus')  # prometheus, influxdb
        self.persistence_config = kwargs.get('monitor_persistence_config', {})
        
        # 任务资源模板
        self.task_resource_templates = kwargs.get('monitor_task_resource_templates', {
            'cpu_intensive': {
                'cpu_limit': 2,
                'memory_limit': 512,
                'execution_time_limit': 300,
                'priority': 5
            },
            'io_intensive': {
                'cpu_limit': 1,
                'memory_limit': 256,
                'execution_time_limit': 600,
                'priority': 3
            },
            'lightweight': {
                'cpu_limit': 0.5,
                'memory_limit': 128,
                'execution_time_limit': 60,
                'priority': 1
            }
        })
        
        self.huey = huey_instance

    def _generate_node_id(self):
        """生成唯一的节点 ID"""
        import socket
        import uuid
        return f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"

    def get_task_resource_config(self, task_name, resource_type=None):
        """获取任务的资源配置，优先使用资源模板"""
        if resource_type and resource_type in self.task_resource_templates:
            return self.task_resource_templates[resource_type]
        
        # 如果没有指定资源类型，返回默认配置
        return {
            'cpu_limit': self.default_cpu_limit,
            'memory_limit': self.default_memory_limit,
            'execution_time_limit': self.default_execution_time_limit,
            'priority': 1
        }

    def update_config(self, **kwargs):
        """动态更新配置"""
        for key, value in kwargs.items():
            if hasattr(self, key):
                setattr(self, key, value)
