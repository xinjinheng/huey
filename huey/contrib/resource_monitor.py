import os
import time
import threading
from collections import deque
from typing import Dict, List, Optional, Callable
from functools import wraps

# 尝试导入 psutil 模块
psutil_available = True
psutil = None

try:
    import psutil
except ImportError:
    psutil_available = False
    psutil = None


class ResourceMonitor:
    """资源监控模块
    定期采集节点资源使用情况，并提供健康状态评估
    """

    def __init__(self,
                 collect_interval: int = 5,
                 aggregate_interval: int = 30,
                 cpu_threshold: float = 80.0,
                 memory_threshold: float = 90.0,
                 disk_threshold: float = 95.0,
                 network_threshold: float = 100.0,
                 callback: Optional[Callable[[Dict], None]] = None):
        """初始化资源监控模块
        
        Args:
            collect_interval: 资源采集间隔（秒）
            aggregate_interval: 资源数据聚合间隔（秒）
            cpu_threshold: CPU 使用率阈值（百分比）
            memory_threshold: 内存使用率阈值（百分比）
            disk_threshold: 磁盘使用率阈值（百分比）
            network_threshold: 网络使用率阈值（百分比）
            callback: 资源数据回调函数
        """
        self.collect_interval = collect_interval
        self.aggregate_interval = aggregate_interval
        self.cpu_threshold = cpu_threshold
        self.memory_threshold = memory_threshold
        self.disk_threshold = disk_threshold
        self.network_threshold = network_threshold
        self.callback = callback

        # 资源数据缓存
        self._cpu_data = deque(maxlen=int(aggregate_interval / collect_interval))
        self._memory_data = deque(maxlen=int(aggregate_interval / collect_interval))
        self._disk_data = deque(maxlen=int(aggregate_interval / collect_interval))
        self._network_data = deque(maxlen=int(aggregate_interval / collect_interval))

        # 运行状态
        self._running = False
        self._collect_thread = None
        self._aggregate_thread = None

        # 节点健康状态
        self._health_status = "normal"

    def start(self):
        """启动资源监控模块"""
        if self._running:
            return

        self._running = True
        self._collect_thread = threading.Thread(target=self._collect_loop,
                                                   daemon=True,
                                                   name="resource_collector")
        self._aggregate_thread = threading.Thread(target=self._aggregate_loop,
                                                     daemon=True,
                                                     name="resource_aggregator")

        self._collect_thread.start()
        self._aggregate_thread.start()

    def stop(self):
        """停止资源监控模块"""
        self._running = False
        if self._collect_thread:
            self._collect_thread.join()
        if self._aggregate_thread:
            self._aggregate_thread.join()

    def is_running(self) -> bool:
        """检查资源监控模块是否正在运行"""
        return self._running

    def get_health_status(self) -> str:
        """获取节点健康状态
        
        Returns:
            健康状态："overload"（过载）、"normal"（正常）、"idle"（空闲）
        """
        return self._health_status

    def get_resource_data(self) -> Dict:
        """获取最新的资源数据
        
        Returns:
            资源数据字典
        """
        return {
            "cpu": self._get_cpu_usage(),
            "memory": self._get_memory_usage(),
            "disk": self._get_disk_usage(),
            "network": self._get_network_usage(),
            "health_status": self._health_status
        }

    def _collect_loop(self):
        """资源采集循环"""
        while self._running:
            # 采集资源数据
            cpu_usage = self._get_cpu_usage()
            memory_usage = self._get_memory_usage()
            disk_usage = self._get_disk_usage()
            network_usage = self._get_network_usage()

            # 缓存资源数据
            self._cpu_data.append(cpu_usage)
            self._memory_data.append(memory_usage)
            self._disk_data.append(disk_usage)
            self._network_data.append(network_usage)

            # 检查阈值并更新健康状态
            self._check_thresholds()

            # 调用回调函数
            if self.callback:
                self.callback({
                    "cpu": cpu_usage,
                    "memory": memory_usage,
                    "disk": disk_usage,
                    "network": network_usage,
                    "health_status": self._health_status
                })

            # 等待下一次采集
            time.sleep(self.collect_interval)

    def _aggregate_loop(self):
        """资源数据聚合循环"""
        while self._running:
            # 这里可以添加资源数据聚合逻辑
            # 例如计算平均值、最大值、最小值等
            time.sleep(self.aggregate_interval)

    def _get_cpu_usage(self) -> float:
        """获取 CPU 使用率"""
        if psutil_available:
            return psutil.cpu_percent()
        else:
            return 0.0

    def _get_memory_usage(self) -> float:
        """获取内存使用率"""
        if psutil_available:
            memory = psutil.virtual_memory()
            return memory.percent
        else:
            return 0.0

    def _get_disk_usage(self) -> float:
        """获取磁盘使用率"""
        if psutil_available:
            disk = psutil.disk_usage('/')
            return (disk.used / disk.total) * 100
        else:
            return 0.0

    def _get_network_usage(self) -> float:
        """获取网络使用率（简化版，返回 0.0）"""
        # 网络使用率计算较为复杂，需要跟踪网络 IO 统计
        # 这里暂时返回 0.0，后续可以扩展
        return 0.0

    def _check_thresholds(self):
        """检查资源阈值并更新健康状态"""
        cpu_usage = self._cpu_data[-1] if self._cpu_data else 0.0
        memory_usage = self._memory_data[-1] if self._memory_data else 0.0
        disk_usage = self._disk_data[-1] if self._disk_data else 0.0

        # 检查是否过载
        if cpu_usage >= self.cpu_threshold or \
           memory_usage >= self.memory_threshold or \
           disk_usage >= self.disk_threshold:
            self._health_status = "overload"
        # 检查是否空闲（CPU 使用率低于 10%）
        elif cpu_usage < 10.0:
            self._health_status = "idle"
        # 正常状态
        else:
            self._health_status = "normal"


class TaskResourceLimiter:
    """任务资源限制模块
    为任务提供资源限制功能"""

    def __init__(self,
                 cpu_limit: Optional[float] = None,
                 memory_limit: Optional[float] = None,
                 time_limit: Optional[int] = None):
        """初始化任务资源限制器
        
        Args:
            cpu_limit: CPU 核心数限制
            memory_limit: 内存使用限制（MB）
            time_limit: 执行时间限制（秒）
        """
        self.cpu_limit = cpu_limit
        self.memory_limit = memory_limit
        self.time_limit = time_limit

    def check_resources(self) -> bool:
        """检查当前系统资源是否满足任务要求
        
        Returns:
            是否满足资源要求
        """
        if not psutil_available:
            # 如果 psutil 模块未安装，默认返回 True
            return True

        # 检查 CPU 限制
        if self.cpu_limit is not None:
            cpu_count = psutil.cpu_count()
            if cpu_count < self.cpu_limit:
                return False

        # 检查内存限制
        if self.memory_limit is not None:
            memory = psutil.virtual_memory()
            available_memory = memory.available / 1024 / 1024  # 转换为 MB
            if available_memory < self.memory_limit:
                return False

        return True

    def enforce_limits(self, task_func: Callable) -> Callable:
        """为任务函数添加资源限制
        
        Args:
            task_func: 任务函数
        
        Returns:
            添加了资源限制的任务函数
        """
        @wraps(task_func)
        def wrapper(*args, **kwargs):
            # 检查资源是否满足
            if not self.check_resources():
                raise Exception("资源不足，无法执行任务")

            # 执行任务
            result = task_func(*args, **kwargs)

            return result

        return wrapper



