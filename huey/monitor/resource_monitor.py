import threading
import time
import psutil
from collections import deque
from enum import Enum


class NodeStatus(Enum):
    """节点状态枚举"""
    IDLE = "idle"  # 空闲
    NORMAL = "normal"  # 正常
    OVERLOADED = "overloaded"  # 过载
    DOWN = "down"  # 下线


class ResourceMonitor:
    """资源监控模块，负责采集和管理节点的资源使用情况"""

    def __init__(self, config):
        self.config = config
        self.is_running = False
        self.monitor_thread = None
        self.aggregate_thread = None
        
        # 原始资源数据缓存（最近 N 次采集结果）
        self.raw_data = deque(maxlen=100)
        
        # 聚合后的资源数据（每 aggregate_interval 秒更新一次）
        self.aggregated_data = {
            'timestamp': 0,
            'cpu_usage': 0.0,
            'memory_usage': 0.0,
            'disk_usage': 0.0,
            'network_io': {
                'sent': 0,
                'received': 0
            },
            'node_status': NodeStatus.NORMAL
        }
        
        # 节点状态
        self.node_status = NodeStatus.NORMAL
        
        # 告警队列
        self.alert_queue = deque(maxlen=100)

    def start(self):
        """启动资源监控"""
        if self.is_running:
            return
            
        self.is_running = True
        
        # 启动资源采集线程
        self.monitor_thread = threading.Thread(target=self._collect_resources, daemon=True)
        self.monitor_thread.start()
        
        # 启动数据聚合线程
        self.aggregate_thread = threading.Thread(target=self._aggregate_data, daemon=True)
        self.aggregate_thread.start()

    def stop(self):
        """停止资源监控"""
        self.is_running = False
        if self.monitor_thread:
            self.monitor_thread.join(timeout=5)
        if self.aggregate_thread:
            self.aggregate_thread.join(timeout=5)

    def _collect_resources(self):
        """定期采集资源使用情况"""
        while self.is_running:
            try:
                # 采集 CPU 使用率
                cpu_usage = psutil.cpu_percent(interval=1)
                
                # 采集内存使用率
                memory = psutil.virtual_memory()
                memory_usage = memory.percent
                
                # 采集磁盘使用率
                disk = psutil.disk_usage('/')
                disk_usage = (disk.used / disk.total) * 100
                
                # 采集网络 IO
                network_io = psutil.net_io_counters()
                
                # 构造资源数据
                resource_data = {
                    'timestamp': time.time(),
                    'cpu_usage': cpu_usage,
                    'memory_usage': memory_usage,
                    'disk_usage': disk_usage,
                    'network_io': {
                        'sent': network_io.bytes_sent,
                        'received': network_io.bytes_recv
                    }
                }
                
                # 添加到原始数据缓存
                self.raw_data.append(resource_data)
                
                # 检查资源阈值，触发告警
                self._check_thresholds(resource_data)
                
            except Exception as e:
                self._add_alert('resource_collection_error', f"资源采集失败: {str(e)}")
            
            # 等待下一次采集
            time.sleep(self.config.collect_interval - 1)  # 减去 interval=1 的时间

    def _aggregate_data(self):
        """定期聚合资源数据"""
        while self.is_running:
            try:
                if not self.raw_data:
                    time.sleep(self.config.aggregate_interval)
                    continue
                
                # 计算最近一段时间的平均值
                total_cpu = 0.0
                total_memory = 0.0
                total_disk = 0.0
                count = len(self.raw_data)
                
                for data in self.raw_data:
                    total_cpu += data['cpu_usage']
                    total_memory += data['memory_usage']
                    total_disk += data['disk_usage']
                
                # 计算平均值
                avg_cpu = total_cpu / count
                avg_memory = total_memory / count
                avg_disk = total_disk / count
                
                # 获取最新的网络 IO 数据
                latest_network_io = self.raw_data[-1]['network_io'] if self.raw_data else {'sent': 0, 'received': 0}
                
                # 更新聚合数据
                self.aggregated_data = {
                    'timestamp': time.time(),
                    'cpu_usage': avg_cpu,
                    'memory_usage': avg_memory,
                    'disk_usage': avg_disk,
                    'network_io': latest_network_io,
                    'node_status': self.node_status
                }
                
                # 更新节点状态
                self._update_node_status(avg_cpu, avg_memory, avg_disk)
                
            except Exception as e:
                self._add_alert('data_aggregation_error', f"数据聚合失败: {str(e)}")
            
            # 等待下一次聚合
            time.sleep(self.config.aggregate_interval)

    def _check_thresholds(self, resource_data):
        """检查资源阈值，触发告警"""
        alerts = []
        
        if resource_data['cpu_usage'] > self.config.cpu_threshold:
            alerts.append(('cpu_threshold_exceeded', f"CPU 使用率过高: {resource_data['cpu_usage']:.2f}%"))
        
        if resource_data['memory_usage'] > self.config.memory_threshold:
            alerts.append(('memory_threshold_exceeded', f"内存使用率过高: {resource_data['memory_usage']:.2f}%"))
        
        if resource_data['disk_usage'] > self.config.disk_threshold:
            alerts.append(('disk_threshold_exceeded', f"磁盘使用率过高: {resource_data['disk_usage']:.2f}%"))
        
        for alert_type, message in alerts:
            self._add_alert(alert_type, message)

    def _update_node_status(self, cpu_usage, memory_usage, disk_usage):
        """更新节点状态"""
        # 检查是否过载
        if (cpu_usage > self.config.cpu_threshold * 0.9 or
            memory_usage > self.config.memory_threshold * 0.9 or
            disk_usage > self.config.disk_threshold * 0.9):
            new_status = NodeStatus.OVERLOADED
        elif (cpu_usage < self.config.cpu_threshold * 0.3 and
              memory_usage < self.config.memory_threshold * 0.3):
            new_status = NodeStatus.IDLE
        else:
            new_status = NodeStatus.NORMAL
        
        # 如果状态发生变化，添加告警
        if new_status != self.node_status:
            self._add_alert('node_status_changed', f"节点状态变化: {self.node_status.value} -> {new_status.value}")
            self.node_status = new_status

    def _add_alert(self, alert_type, message):
        """添加告警到队列"""
        alert = {
            'timestamp': time.time(),
            'type': alert_type,
            'message': message,
            'node_id': self.config.node_id
        }
        self.alert_queue.append(alert)
        
        # 如果启用了告警功能，发送告警
        if self.config.alert_enabled:
            self._send_alert(alert)

    def _send_alert(self, alert):
        """发送告警到配置的渠道"""
        for channel in self.config.alert_channels:
            try:
                if channel == 'email':
                    self._send_email_alert(alert)
                elif channel == 'slack':
                    self._send_slack_alert(alert)
                elif channel == 'webhook':
                    self._send_webhook_alert(alert)
            except Exception as e:
                print(f"告警发送失败 ({channel}): {str(e)}")

    def _send_email_alert(self, alert):
        """发送邮件告警"""
        # 简化实现，实际项目中需要使用邮件库
        email_config = self.config.alert_email_config
        if not email_config:
            return
        
        print(f"发送邮件告警: {alert['message']}")
        # TODO: 实现真正的邮件发送逻辑

    def _send_slack_alert(self, alert):
        """发送 Slack 告警"""
        # 简化实现，实际项目中需要使用 Slack API
        slack_config = self.config.alert_slack_config
        if not slack_config:
            return
        
        print(f"发送 Slack 告警: {alert['message']}")
        # TODO: 实现真正的 Slack 告警发送逻辑

    def _send_webhook_alert(self, alert):
        """发送 Webhook 告警"""
        # 简化实现，实际项目中需要发送 HTTP 请求
        webhook_config = self.config.persistence_config.get('webhook', {})
        if not webhook_config:
            return
        
        print(f"发送 Webhook 告警: {alert['message']}")
        # TODO: 实现真正的 Webhook 告警发送逻辑

    def get_resource_data(self):
        """获取最新的聚合资源数据"""
        return self.aggregated_data.copy()

    def get_node_status(self):
        """获取节点状态"""
        return self.node_status

    def get_alerts(self, limit=10):
        """获取最近的告警信息"""
        return list(self.alert_queue)[-limit:]

    def get_resource_history(self, limit=50):
        """获取资源历史数据"""
        return list(self.raw_data)[-limit:]
