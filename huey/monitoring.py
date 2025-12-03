import psutil
import threading
import time
import logging
from collections import deque
from datetime import datetime
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger('huey.monitoring')

class ResourceMonitor:
    """
    资源监控类，用于采集节点的CPU、内存、网络IO、磁盘IO等指标
    """
    def __init__(self, 
                 node_id: str = "default",
                 collect_interval: int = 5,  # 采集间隔（秒）
                 aggregate_interval: int = 30,  # 聚合间隔（秒）
                 max_history: int = 1000,  # 最大历史记录数
                 cpu_threshold: float = 80.0,  # CPU使用率阈值（百分比）
                 memory_threshold: float = 90.0,  # 内存使用率阈值（百分比）
                 disk_threshold: float = 95.0,  # 磁盘使用率阈值（百分比）
                 network_threshold: float = 100 * 1024 * 1024):  # 网络IO阈值（字节/秒）
        self.node_id = node_id
        self.collect_interval = collect_interval
        self.aggregate_interval = aggregate_interval
        self.max_history = max_history
        self.cpu_threshold = cpu_threshold
        self.memory_threshold = memory_threshold
        self.disk_threshold = disk_threshold
        self.network_threshold = network_threshold
        
        # 资源数据缓存
        self.cpu_history = deque(maxlen=max_history)
        self.memory_history = deque(maxlen=max_history)
        self.network_history = deque(maxlen=max_history)
        self.disk_history = deque(maxlen=max_history)
        
        # 聚合数据
        self.aggregate_data = {}
        
        # 节点健康状态
        self.health_status = "normal"  # normal, overload, idle
        
        # 控制标志
        self._running = False
        self._collect_thread: Optional[threading.Thread] = None
        self._aggregate_thread: Optional[threading.Thread] = None
        
        # 网络IO统计
        self._last_network_stats = psutil.net_io_counters()
        
    def start(self):
        """启动资源监控"""
        if self._running:
            logger.warning("Resource monitor is already running")
            return
            
        self._running = True
        self._collect_thread = threading.Thread(target=self._collect_loop, daemon=True)
        self._aggregate_thread = threading.Thread(target=self._aggregate_loop, daemon=True)
        
        self._collect_thread.start()
        self._aggregate_thread.start()
        logger.info(f"Resource monitor started for node {self.node_id}")
        
    def stop(self):
        """停止资源监控"""
        self._running = False
        if self._collect_thread:
            self._collect_thread.join()
        if self._aggregate_thread:
            self._aggregate_thread.join()
        logger.info(f"Resource monitor stopped for node {self.node_id}")
        
    def _collect_loop(self):
        """资源采集循环"""
        while self._running:
            try:
                self._collect_resources()
            except Exception as e:
                logger.error(f"Error collecting resources: {e}")
            time.sleep(self.collect_interval)
            
    def _aggregate_loop(self):
        """资源聚合循环"""
        while self._running:
            try:
                self._aggregate_resources()
            except Exception as e:
                logger.error(f"Error aggregating resources: {e}")
            time.sleep(self.aggregate_interval)
            
    def _collect_resources(self):
        """采集资源数据"""
        timestamp = datetime.now().isoformat()
        
        # CPU使用率
        cpu_percent = psutil.cpu_percent()
        self.cpu_history.append((timestamp, cpu_percent))
        
        # 内存使用情况
        memory = psutil.virtual_memory()
        memory_percent = memory.percent
        self.memory_history.append((timestamp, memory_percent))
        
        # 网络IO
        network = psutil.net_io_counters()
        network_sent = network.bytes_sent - self._last_network_stats.bytes_sent
        network_recv = network.bytes_recv - self._last_network_stats.bytes_recv
        self._last_network_stats = network
        self.network_history.append((timestamp, network_sent, network_recv))
        
        # 磁盘IO
        disk = psutil.disk_io_counters()
        if disk:
            disk_read = disk.read_bytes
            disk_write = disk.write_bytes
            self.disk_history.append((timestamp, disk_read, disk_write))
            
        # 检查阈值并告警
        self._check_thresholds(cpu_percent, memory_percent, network_sent, network_recv)
        
        # 更新健康状态
        self._update_health_status(cpu_percent, memory_percent)
        
    def _check_thresholds(self, cpu_percent: float, memory_percent: float, 
                         network_sent: int, network_recv: int):
        """检查资源阈值并触发告警"""
        warnings = []
        
        if cpu_percent > self.cpu_threshold:
            warnings.append(f"CPU使用率过高: {cpu_percent:.2f}%")
            
        if memory_percent > self.memory_threshold:
            warnings.append(f"内存使用率过高: {memory_percent:.2f}%")
            
        if network_sent > self.network_threshold or network_recv > self.network_threshold:
            warnings.append(f"网络IO过高: 发送 {network_sent/1024/1024:.2f}MB/s, 接收 {network_recv/1024/1024:.2f}MB/s")
            
        # 磁盘使用率检查
        disk_partitions = psutil.disk_partitions()
        for partition in disk_partitions:
            try:
                usage = psutil.disk_usage(partition.mountpoint)
                if usage.percent > self.disk_threshold:
                    warnings.append(f"磁盘 {partition.mountpoint} 使用率过高: {usage.percent:.2f}%")
            except PermissionError:
                continue
                
        if warnings:
            logger.warning(f"资源阈值告警 - {self.node_id}: {'; '.join(warnings)}")
            
    def _update_health_status(self, cpu_percent: float, memory_percent: float):
        """更新节点健康状态"""
        if cpu_percent > self.cpu_threshold or memory_percent > self.memory_threshold:
            self.health_status = "overload"
        elif cpu_percent < 10 and memory_percent < 20:
            self.health_status = "idle"
        else:
            self.health_status = "normal"
            
    def _aggregate_resources(self):
        """聚合资源数据"""
        timestamp = datetime.now().isoformat()
        
        # 聚合CPU数据
        if self.cpu_history:
            cpu_data = [item[1] for item in self.cpu_history]
            self.aggregate_data['cpu'] = {
                'timestamp': timestamp,
                'avg': sum(cpu_data) / len(cpu_data),
                'max': max(cpu_data),
                'min': min(cpu_data),
                'count': len(cpu_data)
            }
            
        # 聚合内存数据
        if self.memory_history:
            memory_data = [item[1] for item in self.memory_history]
            self.aggregate_data['memory'] = {
                'timestamp': timestamp,
                'avg': sum(memory_data) / len(memory_data),
                'max': max(memory_data),
                'min': min(memory_data),
                'count': len(memory_data)
            }
            
        # 聚合网络数据
        if self.network_history:
            network_sent = [item[1] for item in self.network_history]
            network_recv = [item[2] for item in self.network_history]
            self.aggregate_data['network'] = {
                'timestamp': timestamp,
                'sent_avg': sum(network_sent) / len(network_sent),
                'sent_max': max(network_sent),
                'recv_avg': sum(network_recv) / len(network_recv),
                'recv_max': max(network_recv),
                'count': len(network_sent)
            }
            
        # 聚合磁盘数据
        if self.disk_history:
            disk_read = [item[1] for item in self.disk_history]
            disk_write = [item[2] for item in self.disk_history]
            self.aggregate_data['disk'] = {
                'timestamp': timestamp,
                'read_avg': sum(disk_read) / len(disk_read),
                'read_max': max(disk_read),
                'write_avg': sum(disk_write) / len(disk_write),
                'write_max': max(disk_write),
                'count': len(disk_read)
            }
            
    def get_current_resources(self) -> Dict:
        """获取当前资源使用情况"""
        resources = {
            'node_id': self.node_id,
            'health_status': self.health_status,
            'timestamp': datetime.now().isoformat()
        }
        
        # CPU
        if self.cpu_history:
            resources['cpu'] = self.cpu_history[-1][1]
            
        # 内存
        if self.memory_history:
            resources['memory'] = self.memory_history[-1][1]
            
        # 网络
        if self.network_history:
            resources['network_sent'] = self.network_history[-1][1]
            resources['network_recv'] = self.network_history[-1][2]
            
        # 磁盘
        if self.disk_history:
            resources['disk_read'] = self.disk_history[-1][1]
            resources['disk_write'] = self.disk_history[-1][2]
            
        return resources
        
    def get_aggregate_data(self) -> Dict:
        """获取聚合后的资源数据"""
        return self.aggregate_data.copy()
        
    def get_history_data(self, metric: str, limit: int = 100) -> List:
        """获取历史资源数据"""
        if metric == 'cpu':
            return list(self.cpu_history)[-limit:]
        elif metric == 'memory':
            return list(self.memory_history)[-limit:]
        elif metric == 'network':
            return list(self.network_history)[-limit:]
        elif metric == 'disk':
            return list(self.disk_history)[-limit:]
        else:
            raise ValueError(f"Unknown metric: {metric}")

class TaskResourceLimit:
    """
    任务资源限制类
    """
    def __init__(self,
                 cpu_limit: Optional[float] = None,  # CPU核心数上限
                 memory_limit: Optional[int] = None,  # 内存上限（字节）
                 time_limit: Optional[int] = None,  # 执行时间上限（秒）
                 io_limit: Optional[int] = None):  # IO上限（字节/秒）
        self.cpu_limit = cpu_limit
        self.memory_limit = memory_limit
        self.time_limit = time_limit
        self.io_limit = io_limit
        
    def check_resource_availability(self, monitor: ResourceMonitor) -> Tuple[bool, str]:
        """检查资源是否可用"""
        current = monitor.get_current_resources()
        
        # 检查CPU
        if self.cpu_limit and current.get('cpu', 0) > self.cpu_limit:
            return False, f"CPU资源不足: 当前 {current['cpu']:.2f}%, 限制 {self.cpu_limit:.2f}%"
            
        # 检查内存
        if self.memory_limit and current.get('memory', 0) > self.memory_limit:
            return False, f"内存资源不足: 当前 {current['memory']:.2f}%, 限制 {self.memory_limit:.2f}%"
            
        # 检查网络IO
        if self.io_limit:
            network_sent = current.get('network_sent', 0)
            network_recv = current.get('network_recv', 0)
            if network_sent > self.io_limit or network_recv > self.io_limit:
                return False, f"网络IO资源不足: 发送 {network_sent/1024/1024:.2f}MB/s, 接收 {network_recv/1024/1024:.2f}MB/s, 限制 {self.io_limit/1024/1024:.2f}MB/s"
                
        return True, "资源可用"

# 预设资源模板
RESOURCE_TEMPLATES = {
    'io_intensive': TaskResourceLimit(
        cpu_limit=50.0,
        memory_limit=500 * 1024 * 1024,  # 500MB
        time_limit=300,  # 5分钟
        io_limit=50 * 1024 * 1024  # 50MB/s
    ),
    'cpu_intensive': TaskResourceLimit(
        cpu_limit=80.0,
        memory_limit=1024 * 1024 * 1024,  # 1GB
        time_limit=600,  # 10分钟
        io_limit=10 * 1024 * 1024  # 10MB/s
    ),
    'lightweight': TaskResourceLimit(
        cpu_limit=30.0,
        memory_limit=100 * 1024 * 1024,  # 100MB
        time_limit=60,  # 1分钟
        io_limit=5 * 1024 * 1024  # 5MB/s
    )
}

def get_resource_template(template_name: str) -> TaskResourceLimit:
    """获取预设的资源模板"""
    if template_name not in RESOURCE_TEMPLATES:
        raise ValueError(f"Unknown resource template: {template_name}")
    return RESOURCE_TEMPLATES[template_name]
