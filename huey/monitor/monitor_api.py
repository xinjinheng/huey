import threading
import time
from flask import Flask, jsonify, request
from prometheus_client import generate_latest, CollectorRegistry, Gauge, Counter


class MonitorAPI:
    """监控与告警接口模块，提供 HTTP 接口暴露节点资源数据与任务执行状态"""

    def __init__(self, config, resource_monitor, task_limiter, scheduler_optimizer):
        self.config = config
        self.resource_monitor = resource_monitor
        self.task_limiter = task_limiter
        self.scheduler_optimizer = scheduler_optimizer
        self.app = Flask(__name__)
        self.is_running = False
        self.api_thread = None
        
        # Prometheus 指标注册
        self.prometheus_registry = CollectorRegistry()
        self._init_prometheus_metrics()
        
        # 注册路由
        self._register_routes()

    def _init_prometheus_metrics(self):
        """初始化 Prometheus 指标"""
        # 节点资源指标
        self.cpu_usage_gauge = Gauge(
            'huey_node_cpu_usage_percent',
            'Node CPU usage percentage',
            ['node_id'],
            registry=self.prometheus_registry
        )
        
        self.memory_usage_gauge = Gauge(
            'huey_node_memory_usage_percent',
            'Node memory usage percentage',
            ['node_id'],
            registry=self.prometheus_registry
        )
        
        self.disk_usage_gauge = Gauge(
            'huey_node_disk_usage_percent',
            'Node disk usage percentage',
            ['node_id'],
            registry=self.prometheus_registry
        )
        
        # 任务指标
        self.running_tasks_gauge = Gauge(
            'huey_running_tasks_total',
            'Number of running tasks',
            ['node_id'],
            registry=self.prometheus_registry
        )
        
        self.max_concurrency_gauge = Gauge(
            'huey_max_concurrency',
            'Maximum number of concurrent tasks',
            ['node_id'],
            registry=self.prometheus_registry
        )
        
        # 告警指标
        self.alerts_counter = Counter(
            'huey_alerts_total',
            'Total number of alerts',
            ['node_id', 'alert_type'],
            registry=self.prometheus_registry
        )
        
        # 任务资源指标
        self.task_cpu_limit_gauge = Gauge(
            'huey_task_cpu_limit',
            'Task CPU limit in cores',
            ['node_id', 'task_name'],
            registry=self.prometheus_registry
        )
        
        self.task_memory_limit_gauge = Gauge(
            'huey_task_memory_limit_mb',
            'Task memory limit in MB',
            ['node_id', 'task_name'],
            registry=self.prometheus_registry
        )

    def _register_routes(self):
        """注册 API 路由"""
        @self.app.route('/api/health', methods=['GET'])
        def health():
            """健康检查接口"""
            return jsonify({
                'status': 'healthy',
                'node_id': self.config.node_id,
                'timestamp': time.time()
            }), 200
        
        @self.app.route('/api/resource', methods=['GET'])
        def get_resource_data():
            """获取节点资源数据"""
            resource_data = self.resource_monitor.get_resource_data()
            node_status = self.resource_monitor.get_node_status()
            
            return jsonify({
                'node_id': self.config.node_id,
                'status': node_status.value,
                'resource_data': resource_data
            }), 200
        
        @self.app.route('/api/tasks', methods=['GET'])
        def get_task_data():
            """获取任务执行数据"""
            running_tasks = self.task_limiter.get_running_tasks()
            task_stats = self.task_limiter.get_task_stats()
            
            return jsonify({
                'node_id': self.config.node_id,
                'running_tasks': len(running_tasks),
                'max_concurrency': task_stats['max_concurrency'],
                'total_cpu_limit': task_stats['total_cpu_limit'],
                'total_memory_limit': task_stats['total_memory_limit'],
                'tasks': [{
                    'task_id': task_id,
                    'start_time': start_time,
                    'resource_config': resource_config
                } for task_id, (start_time, resource_config) in running_tasks.items()]
            }), 200
        
        @self.app.route('/api/alerts', methods=['GET'])
        def get_alerts():
            """获取告警信息"""
            limit = request.args.get('limit', 10, type=int)
            alerts = self.resource_monitor.get_alerts(limit)
            
            return jsonify({
                'node_id': self.config.node_id,
                'alerts': alerts
            }), 200
        
        @self.app.route('/api/scheduling/logs', methods=['GET'])
        def get_scheduling_logs():
            """获取调度决策日志"""
            limit = request.args.get('limit', 50, type=int)
            logs = self.scheduler_optimizer.get_scheduling_logs(limit)
            
            return jsonify({
                'node_id': self.config.node_id,
                'logs': logs
            }), 200
        
        @self.app.route('/api/nodes', methods=['GET'])
        def get_nodes():
            """获取节点列表及资源状态"""
            node_cache = self.scheduler_optimizer.get_node_resource_cache()
            
            return jsonify({
                'nodes': [{
                    'node_id': node_id,
                    'status': node_info['status'],
                    'resource_data': node_info['resource_data'],
                    'task_stats': node_info['task_stats'],
                    'last_updated': node_info['timestamp']
                } for node_id, node_info in node_cache.items()]
            }), 200
        
        @self.app.route('/api/config', methods=['GET', 'PUT'])
        def config():
            """获取或更新配置"""
            if request.method == 'GET':
                # 获取配置
                config_dict = {
                    key: getattr(self.config, key)
                    for key in dir(self.config)
                    if not key.startswith('_') and isinstance(getattr(self.config, key), (str, int, float, bool, dict, list))
                }
                return jsonify(config_dict), 200
            
            elif request.method == 'PUT':
                # 更新配置
                config_data = request.get_json()
                self.config.update_config(**config_data)
                return jsonify({'message': '配置更新成功'}), 200
        
        @self.app.route('/metrics', methods=['GET'])
        def metrics():
            """Prometheus 指标接口"""
            # 更新 Prometheus 指标
            self._update_prometheus_metrics()
            
            # 返回 Prometheus 格式的指标数据
            return generate_latest(self.prometheus_registry), 200
        
        @self.app.route('/api/migration', methods=['GET'])
        def get_migration_queue():
            """获取任务迁移队列"""
            migrations = self.scheduler_optimizer.get_migration_queue()
            return jsonify({
                'node_id': self.config.node_id,
                'migrations': migrations
            }), 200

    def _update_prometheus_metrics(self):
        """更新 Prometheus 指标"""
        node_id = self.config.node_id
        
        # 更新节点资源指标
        resource_data = self.resource_monitor.get_resource_data()
        self.cpu_usage_gauge.labels(node_id=node_id).set(resource_data['cpu_usage'])
        self.memory_usage_gauge.labels(node_id=node_id).set(resource_data['memory_usage'])
        self.disk_usage_gauge.labels(node_id=node_id).set(resource_data['disk_usage'])
        
        # 更新任务指标
        task_stats = self.task_limiter.get_task_stats()
        self.running_tasks_gauge.labels(node_id=node_id).set(task_stats['running_tasks'])
        self.max_concurrency_gauge.labels(node_id=node_id).set(task_stats['max_concurrency'])
        
        # 更新告警指标
        alerts = self.resource_monitor.get_alerts()
        for alert in alerts:
            self.alerts_counter.labels(node_id=node_id, alert_type=alert['type']).inc()
        
        # 更新任务资源指标
        running_tasks = self.task_limiter.get_running_tasks()
        for task_id, (start_time, resource_config) in running_tasks.items():
            task_name = resource_config['task_name']
            self.task_cpu_limit_gauge.labels(node_id=node_id, task_name=task_name).set(resource_config['cpu_limit'])
            self.task_memory_limit_gauge.labels(node_id=node_id, task_name=task_name).set(resource_config['memory_limit'])

    def start(self):
        """启动 API 服务器"""
        if not self.config.api_enabled or self.is_running:
            return
            
        self.is_running = True
        self.api_thread = threading.Thread(
            target=self.app.run,
            kwargs={
                'host': self.config.api_host,
                'port': self.config.api_port,
                'debug': False,
                'use_reloader': False
            },
            daemon=True
        )
        self.api_thread.start()

    def stop(self):
        """停止 API 服务器"""
        self.is_running = False
        if self.api_thread:
            self.api_thread.join(timeout=5)

    def get_api_url(self):
        """获取 API 服务器 URL"""
        if not self.config.api_enabled:
            return None
        return f"http://{self.config.api_host}:{self.config.api_port}"
