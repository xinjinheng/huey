import json
import logging
from typing import Dict, List, Optional
from datetime import datetime

from flask import Flask, Response, jsonify, request

from huey.monitoring import ResourceMonitor
from huey.scheduler import DynamicScheduler

logger = logging.getLogger('huey.monitoring_api')

class MonitoringAPI:
    """
    监控与告警API模块，提供HTTP接口暴露节点资源数据与任务执行状态
    """
    def __init__(self, 
                 monitor: ResourceMonitor,
                 scheduler: Optional[DynamicScheduler] = None,
                 host: str = '0.0.0.0',
                 port: int = 8888):
        self.monitor = monitor
        self.scheduler = scheduler
        self.host = host
        self.port = port
        self.app = Flask(__name__)
        self._setup_routes()
        
        # 告警配置
        self.alert_config = {
            'email': False,
            'slack': False,
            'webhook': None
        }
        
        # 告警历史
        self.alert_history: List[Dict] = []
        self._max_alerts = 1000
        
    def _setup_routes(self):
        """设置API路由"""
        # 健康检查
        @self.app.route('/health', methods=['GET'])
        def health():
            return jsonify({'status': 'healthy', 'timestamp': datetime.now().isoformat()})
            
        # 获取当前资源使用情况
        @self.app.route('/resources/current', methods=['GET'])
        def get_current_resources():
            resources = self.monitor.get_current_resources()
            return jsonify(resources)
            
        # 获取聚合资源数据
        @self.app.route('/resources/aggregate', methods=['GET'])
        def get_aggregate_resources():
            aggregate = self.monitor.get_aggregate_data()
            return jsonify(aggregate)
            
        # 获取历史资源数据
        @self.app.route('/resources/history/<metric>', methods=['GET'])
        def get_history_resources(metric):
            try:
                limit = request.args.get('limit', 100, type=int)
                history = self.monitor.get_history_data(metric, limit)
                return jsonify(history)
            except ValueError as e:
                return jsonify({'error': str(e)}), 400
                
        # 获取节点状态（如果有调度器）
        @self.app.route('/nodes/status', methods=['GET'])
        def get_nodes_status():
            if not self.scheduler:
                return jsonify({'error': 'Scheduler not available'}), 400
                
            status = self.scheduler.get_node_status()
            return jsonify(status)
            
        # 获取调度日志
        @self.app.route('/scheduler/logs', methods=['GET'])
        def get_scheduler_logs():
            if not self.scheduler:
                return jsonify({'error': 'Scheduler not available'}), 400
                
            limit = request.args.get('limit', 100, type=int)
            logs = self.scheduler.get_scheduling_logs(limit)
            return jsonify(logs)
            
        # 获取告警历史
        @self.app.route('/alerts/history', methods=['GET'])
        def get_alert_history():
            limit = request.args.get('limit', 100, type=int)
            return jsonify(self.alert_history[-limit:])
            
        # Prometheus指标格式
        @self.app.route('/metrics', methods=['GET'])
        def get_prometheus_metrics():
            metrics = self._generate_prometheus_metrics()
            return Response(metrics, mimetype='text/plain')
            
        # 配置告警
        @self.app.route('/alerts/config', methods=['POST'])
        def configure_alerts():
            try:
                config = request.get_json()
                self.alert_config.update(config)
                return jsonify({'message': 'Alert configuration updated successfully'})
            except Exception as e:
                return jsonify({'error': str(e)}), 400
                
    def _generate_prometheus_metrics(self) -> str:
        """生成Prometheus格式的指标"""
        metrics = []
        timestamp = int(datetime.now().timestamp())
        
        # 当前资源指标
        current = self.monitor.get_current_resources()
        
        metrics.append(f"# HELP huey_cpu_usage CPU usage percentage")
        metrics.append(f"# TYPE huey_cpu_usage gauge")
        metrics.append(f"huey_cpu_usage{{node_id="{current['node_id']}"}} {current.get('cpu', 0)} {timestamp}")
        
        metrics.append(f"# HELP huey_memory_usage Memory usage percentage")
        metrics.append(f"# TYPE huey_memory_usage gauge")
        metrics.append(f"huey_memory_usage{{node_id="{current['node_id']}"}} {current.get('memory', 0)} {timestamp}")
        
        metrics.append(f"# HELP huey_network_sent Network bytes sent per second")
        metrics.append(f"# TYPE huey_network_sent gauge")
        metrics.append(f"huey_network_sent{{node_id="{current['node_id']}"}} {current.get('network_sent', 0)} {timestamp}")
        
        metrics.append(f"# HELP huey_network_recv Network bytes received per second")
        metrics.append(f"# TYPE huey_network_recv gauge")
        metrics.append(f"huey_network_recv{{node_id="{current['node_id']}"}} {current.get('network_recv', 0)} {timestamp}")
        
        metrics.append(f"# HELP huey_disk_read Disk bytes read")
        metrics.append(f"# TYPE huey_disk_read gauge")
        metrics.append(f"huey_disk_read{{node_id="{current['node_id']}"}} {current.get('disk_read', 0)} {timestamp}")
        
        metrics.append(f"# HELP huey_disk_write Disk bytes written")
        metrics.append(f"# TYPE huey_disk_write gauge")
        metrics.append(f"huey_disk_write{{node_id="{current['node_id']}"}} {current.get('disk_write', 0)} {timestamp}")
        
        metrics.append(f"# HELP huey_node_health Node health status (0=idle, 1=normal, 2=overload)")
        metrics.append(f"# TYPE huey_node_health gauge")
        health_value = 1  # normal
        if current['health_status'] == 'idle':
            health_value = 0
        elif current['health_status'] == 'overload':
            health_value = 2
        metrics.append(f"huey_node_health{{node_id="{current['node_id']}",status="{current['health_status']}"}} {health_value} {timestamp}")
        
        # 调度器指标
        if self.scheduler:
            node_status = self.scheduler.get_node_status()
            for node_id, status in node_status.items():
                metrics.append(f"# HELP huey_node_active_tasks Number of active tasks on node")
                metrics.append(f"# TYPE huey_node_active_tasks gauge")
                metrics.append(f"huey_node_active_tasks{{node_id="{node_id}"}} {status['active_tasks']} {timestamp}")
                
                metrics.append(f"# HELP huey_node_pending_tasks Number of pending tasks on node")
                metrics.append(f"# TYPE huey_node_pending_tasks gauge")
                metrics.append(f"huey_node_pending_tasks{{node_id="{node_id}"}} {status['pending_tasks']} {timestamp}")
                
                metrics.append(f"# HELP huey_node_load_score Node load score")
                metrics.append(f"# TYPE huey_node_load_score gauge")
                metrics.append(f"huey_node_load_score{{node_id="{node_id}"}} {status['load_score']:.2f} {timestamp}")
                
        return '\n'.join(metrics) + '\n'
        
    def trigger_alert(self, alert_type: str, message: str, details: Dict = None):
        """触发告警"""
        alert = {
            'timestamp': datetime.now().isoformat(),
            'type': alert_type,
            'message': message,
            'details': details or {}
        }
        
        self.alert_history.append(alert)
        if len(self.alert_history) > self._max_alerts:
            self.alert_history.pop(0)
            
        logger.warning(f"ALERT {alert_type}: {message}")
        
        # 根据配置发送告警
        self._send_alert(alert)
        
    def _send_alert(self, alert: Dict):
        """发送告警到配置的渠道"""
        # 邮件告警
        if self.alert_config.get('email'):
            self._send_email_alert(alert)
            
        # Slack告警
        if self.alert_config.get('slack'):
            self._send_slack_alert(alert)
            
        # Webhook告警
        if self.alert_config.get('webhook'):
            self._send_webhook_alert(alert)
            
    def _send_email_alert(self, alert: Dict):
        """发送邮件告警"""
        # 简化实现，实际项目中需要配置邮件服务器
        logger.info(f"Sending email alert: {alert['message']}")
        
    def _send_slack_alert(self, alert: Dict):
        """发送Slack告警"""
        # 简化实现，实际项目中需要配置Slack webhook
        logger.info(f"Sending Slack alert: {alert['message']}")
        
    def _send_webhook_alert(self, alert: Dict):
        """发送Webhook告警"""
        # 简化实现，实际项目中需要调用外部webhook
        logger.info(f"Sending webhook alert to {self.alert_config['webhook']}: {alert['message']}")
        
    def run(self, debug: bool = False):
        """启动API服务器"""
        logger.info(f"Starting monitoring API on http://{self.host}:{self.port}")
        self.app.run(host=self.host, port=self.port, debug=debug, use_reloader=False)
        
    def run_in_background(self, debug: bool = False):
        """在后台线程中启动API服务器"""
        import threading
        thread = threading.Thread(target=self.run, args=(debug,), daemon=True)
        thread.start()
        return thread

class MonitoringDataPersistence:
    """
    监控数据持久化存储模块
    """
    def __init__(self, storage_backend: str = 'influxdb', **kwargs):
        self.storage_backend = storage_backend
        self.client = self._init_client(**kwargs)
        
    def _init_client(self, **kwargs):
        """初始化存储客户端"""
        if self.storage_backend == 'influxdb':
            return self._init_influxdb_client(**kwargs)
        elif self.storage_backend == 'prometheus':
            return self._init_prometheus_client(**kwargs)
        else:
            raise ValueError(f"Unsupported storage backend: {self.storage_backend}")
            
    def _init_influxdb_client(self, **kwargs):
        """初始化InfluxDB客户端"""
        try:
            from influxdb import InfluxDBClient
            return InfluxDBClient(**kwargs)
        except ImportError:
            logger.warning("InfluxDB client not installed, falling back to dummy client")
            return None
            
    def _init_prometheus_client(self, **kwargs):
        """初始化Prometheus客户端"""
        try:
            from prometheus_client import CollectorRegistry, Gauge
            return CollectorRegistry()
        except ImportError:
            logger.warning("Prometheus client not installed, falling back to dummy client")
            return None
            
    def write_metrics(self, metrics: List[Dict]):
        """写入监控指标"""
        if not self.client:
            return
            
        if self.storage_backend == 'influxdb':
            self._write_to_influxdb(metrics)
        elif self.storage_backend == 'prometheus':
            self._write_to_prometheus(metrics)
            
    def _write_to_influxdb(self, metrics: List[Dict]):
        """写入InfluxDB"""
        try:
            self.client.write_points(metrics)
        except Exception as e:
            logger.error(f"Error writing to InfluxDB: {e}")
            
    def _write_to_prometheus(self, metrics: List[Dict]):
        """写入Prometheus"""
        try:
            from prometheus_client import Gauge
            
            for metric in metrics:
                gauge = Gauge(
                    metric['measurement'],
                    metric.get('tags', {}).get('description', ''),
                    metric.get('tags', {}).keys(),
                    registry=self.client
                )
                
                tags = metric.get('tags', {})
                value = metric.get('fields', {}).get('value', 0)
                
                gauge.labels(**tags).set(value)
                
        except Exception as e:
            logger.error(f"Error writing to Prometheus: {e}")
            
    def query_metrics(self, query: str, **kwargs) -> List[Dict]:
        """查询监控指标"""
        if not self.client:
            return []
            
        if self.storage_backend == 'influxdb':
            return self._query_influxdb(query, **kwargs)
        elif self.storage_backend == 'prometheus':
            return self._query_prometheus(query, **kwargs)
        
        return []
        
    def _query_influxdb(self, query: str, **kwargs) -> List[Dict]:
        """查询InfluxDB"""
        try:
            result = self.client.query(query, **kwargs)
            return list(result.get_points())
        except Exception as e:
            logger.error(f"Error querying InfluxDB: {e}")
            return []
            
    def _query_prometheus(self, query: str, **kwargs) -> List[Dict]:
        """查询Prometheus"""
        try:
            from prometheus_client import query as prom_query
            result = prom_query.query(self.client, query, **kwargs)
            return [{'metric': r.metric, 'value': r.value} for r in result]
        except Exception as e:
            logger.error(f"Error querying Prometheus: {e}")
            return []
