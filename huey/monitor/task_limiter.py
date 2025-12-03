import threading
import time
import signal
from functools import wraps
from contextlib import contextmanager


class TaskResourceError(Exception):
    """任务资源相关错误"""
    pass


class TaskResourceLimitExceeded(TaskResourceError):
    """任务资源限制超出"""
    pass


class TaskResourcePreCheckFailed(TaskResourceError):
    """任务资源预检查失败"""
    pass


class TaskLimiter:
    """任务资源限制模块，负责为任务添加资源限制和预检查功能"""

    def __init__(self, config, resource_monitor):
        self.config = config
        self.resource_monitor = resource_monitor
        self.running_tasks = {}  # task_id: (start_time, resource_config)
        self.task_lock = threading.Lock()

    def task_resource_limit(self, cpu_limit=None, memory_limit=None, 
                           execution_time_limit=None, resource_type=None):
        """任务资源限制装饰器"""
        def decorator(fn):
            @wraps(fn)
            def wrapper(*args, **kwargs):
                # 获取任务资源配置
                resource_config = self._get_task_resource_config(
                    fn.__name__, cpu_limit, memory_limit, 
                    execution_time_limit, resource_type
                )
                
                # 任务执行前的资源预检查
                self._pre_check_resource(resource_config)
                
                # 生成唯一任务 ID
                task_id = self._generate_task_id(fn.__name__, args, kwargs)
                
                # 记录任务开始时间和资源配置
                with self.task_lock:
                    self.running_tasks[task_id] = (time.time(), resource_config)
                
                try:
                    # 使用资源限制上下文执行任务
                    with self._resource_limit_context(resource_config):
                        result = fn(*args, **kwargs)
                    return result
                except TaskResourceLimitExceeded as e:
                    # 资源限制超出处理
                    self._handle_resource_exceeded(task_id, e)
                    raise
                finally:
                    # 移除任务记录
                    with self.task_lock:
                        if task_id in self.running_tasks:
                            del self.running_tasks[task_id]
            return wrapper
        return decorator

    def _get_task_resource_config(self, task_name, cpu_limit, memory_limit, 
                                 execution_time_limit, resource_type):
        """获取任务的资源配置"""
        # 从装饰器参数获取配置
        config = {
            'cpu_limit': cpu_limit,
            'memory_limit': memory_limit,
            'execution_time_limit': execution_time_limit,
            'task_name': task_name
        }
        
        # 如果指定了资源类型，使用模板配置
        if resource_type:
            template = self.config.get_task_resource_config(task_name, resource_type)
            for key, value in template.items():
                if config.get(key) is None:
                    config[key] = value
        
        # 使用默认配置填充缺失项
        if config['cpu_limit'] is None:
            config['cpu_limit'] = self.config.default_cpu_limit
        if config['memory_limit'] is None:
            config['memory_limit'] = self.config.default_memory_limit
        if config['execution_time_limit'] is None:
            config['execution_time_limit'] = self.config.default_execution_time_limit
        
        return config

    def _pre_check_resource(self, resource_config):
        """任务执行前的资源预检查"""
        # 检查节点状态
        node_status = self.resource_monitor.get_node_status()
        if node_status == 'overloaded':
            raise TaskResourcePreCheckFailed("节点过载，无法执行新任务")
        
        # 检查当前运行任务数量
        with self.task_lock:
            current_concurrency = len(self.running_tasks)
            if current_concurrency >= self.config.max_concurrency:
                raise TaskResourcePreCheckFailed(f"节点并发数已达上限: {current_concurrency}/{self.config.max_concurrency}")
        
        # 检查 CPU 资源
        if resource_config['cpu_limit'] > 0:
            current_cpu = self.resource_monitor.get_resource_data()['cpu_usage']
            if current_cpu + (resource_config['cpu_limit'] * 10) > self.config.cpu_threshold:
                raise TaskResourcePreCheckFailed("CPU 资源不足，无法执行任务")
        
        # 检查内存资源
        if resource_config['memory_limit'] > 0:
            current_memory = self.resource_monitor.get_resource_data()['memory_usage']
            if current_memory + (resource_config['memory_limit'] / 10) > self.config.memory_threshold:
                raise TaskResourcePreCheckFailed("内存资源不足，无法执行任务")

    @contextmanager
    def _resource_limit_context(self, resource_config):
        """资源限制上下文管理器"""
        # 设置执行时间限制
        timer = None
        if resource_config['execution_time_limit'] > 0:
            def timeout_handler(signum, frame):
                raise TaskResourceLimitExceeded("任务执行时间超出限制")
            
            # 设置信号定时器
            signal.signal(signal.SIGALRM, timeout_handler)
            signal.alarm(resource_config['execution_time_limit'])
            timer = True
        
        try:
            yield
        finally:
            # 清理定时器
            if timer:
                signal.alarm(0)
        
        # TODO: 实现 CPU 和内存限制
        # 注意：跨平台的 CPU 和内存限制实现比较复杂，这里仅提供框架
        # 可以考虑使用第三方库如 psutil 来监控和限制任务资源

    def _handle_resource_exceeded(self, task_id, exception):
        """处理资源限制超出的情况"""
        # 记录资源限制超出事件
        alert = {
            'timestamp': time.time(),
            'type': 'task_resource_limit_exceeded',
            'message': f"任务 {task_id} 资源限制超出: {str(exception)}",
            'node_id': self.config.node_id,
            'task_id': task_id
        }
        self.resource_monitor._add_alert(alert['type'], alert['message'])
        
        # TODO: 实现任务暂停、降级或转移逻辑
        # 这里可以根据配置决定是暂停任务、降级处理还是转移到其他节点

    def _generate_task_id(self, task_name, args, kwargs):
        """生成唯一的任务 ID"""
        import hashlib
        import json
        
        # 使用任务名称、参数和时间戳生成唯一 ID
        task_info = {
            'task_name': task_name,
            'args': args,
            'kwargs': kwargs,
            'timestamp': time.time()
        }
        
        # 生成哈希值作为任务 ID
        task_hash = hashlib.md5(json.dumps(task_info, sort_keys=True).encode('utf-8')).hexdigest()
        return f"{task_name}-{task_hash[:8]}"

    def get_running_tasks(self):
        """获取当前运行的任务列表"""
        with self.task_lock:
            return self.running_tasks.copy()

    def get_task_stats(self):
        """获取任务统计信息"""
        with self.task_lock:
            running_tasks = len(self.running_tasks)
            
            # 计算资源使用总和
            total_cpu_limit = 0.0
            total_memory_limit = 0
            
            for start_time, resource_config in self.running_tasks.values():
                if resource_config['cpu_limit'] > 0:
                    total_cpu_limit += resource_config['cpu_limit']
                if resource_config['memory_limit'] > 0:
                    total_memory_limit += resource_config['memory_limit']
            
            return {
                'running_tasks': running_tasks,
                'max_concurrency': self.config.max_concurrency,
                'total_cpu_limit': total_cpu_limit,
                'total_memory_limit': total_memory_limit
            }

    def can_accept_task(self, resource_config):
        """检查节点是否可以接受新任务"""
        try:
            self._pre_check_resource(resource_config)
            return True
        except TaskResourcePreCheckFailed:
            return False
