import threading
import time


class MonitorManager:
    """监控管理器，统一管理所有监控组件的生命周期"""

    def __init__(self, huey_instance, **kwargs):
        from .config import MonitorConfig
        from .resource_monitor import ResourceMonitor
        from .task_limiter import TaskLimiter
        from .scheduler_optimizer import SchedulerOptimizer
        from .monitor_api import MonitorAPI
        
        # 初始化配置
        self.config = MonitorConfig(huey_instance, **kwargs)
        
        # 初始化监控组件
        self.resource_monitor = ResourceMonitor(self.config)
        self.task_limiter = TaskLimiter(self.config, self.resource_monitor)
        self.scheduler_optimizer = SchedulerOptimizer(self.config, self.resource_monitor, self.task_limiter)
        self.monitor_api = MonitorAPI(self.config, self.resource_monitor, self.task_limiter, self.scheduler_optimizer)
        
        self.is_running = False
        self.huey = huey_instance
        
        # 注册 Huey 信号处理
        self._register_huey_signals()

    def _register_huey_signals(self):
        """注册 Huey 信号处理"""
        # 注册任务执行前的信号
        @self.huey.signal('pre_execute')
        def pre_execute_handler(task):
            """任务执行前的资源预检查"""
            # 如果任务有资源配置，进行预检查
            if hasattr(task, 'resource_config'):
                try:
                    self.task_limiter._pre_check_resource(task.resource_config)
                except Exception as e:
                    from huey.exceptions import TaskException
                    raise TaskException(f"任务资源预检查失败: {str(e)}")
        
        # 注册任务执行后的信号
        @self.huey.signal('post_execute')
        def post_execute_handler(task, result):
            """任务执行后的资源清理"""
            pass
        
        # 注册任务失败后的信号
        @self.huey.signal('error')
        def error_handler(task, exc):
            """任务失败后的处理"""
            pass

    def start(self):
        """启动所有监控组件"""
        if not self.config.enabled or self.is_running:
            return
            
        self.is_running = True
        
        # 启动资源监控
        self.resource_monitor.start()
        
        # 启动调度优化器
        self.scheduler_optimizer.start()
        
        # 启动 API 服务器
        self.monitor_api.start()
        
        print(f"Huey 监控系统已启动 (节点 ID: {self.config.node_id})")
        if self.config.api_enabled:
            print(f"监控 API 地址: {self.monitor_api.get_api_url()}")

    def stop(self):
        """停止所有监控组件"""
        if not self.is_running:
            return
            
        self.is_running = False
        
        # 停止 API 服务器
        self.monitor_api.stop()
        
        # 停止调度优化器
        self.scheduler_optimizer.stop()
        
        # 停止资源监控
        self.resource_monitor.stop()
        
        print("Huey 监控系统已停止")

    def task(self, *args, **kwargs):
        """带资源限制的任务装饰器"""
        # 提取资源限制参数
        cpu_limit = kwargs.pop('cpu_limit', None)
        memory_limit = kwargs.pop('memory_limit', None)
        execution_time_limit = kwargs.pop('execution_time_limit', None)
        resource_type = kwargs.pop('resource_type', None)
        
        # 获取原始的 task 装饰器
        task_decorator = self.huey.task(*args, **kwargs)
        
        def decorator(fn):
            # 应用资源限制装饰器
            limited_fn = self.task_limiter.task_resource_limit(
                cpu_limit=cpu_limit,
                memory_limit=memory_limit,
                execution_time_limit=execution_time_limit,
                resource_type=resource_type
            )(fn)
            
            # 应用原始的 task 装饰器
            task_obj = task_decorator(limited_fn)
            
            # 保存资源配置到任务对象
            task_obj.resource_config = self.task_limiter._get_task_resource_config(
                fn.__name__, cpu_limit, memory_limit, execution_time_limit, resource_type
            )
            
            return task_obj
        
        return decorator

    def periodic_task(self, *args, **kwargs):
        """带资源限制的周期性任务装饰器"""
        # 提取资源限制参数
        cpu_limit = kwargs.pop('cpu_limit', None)
        memory_limit = kwargs.pop('memory_limit', None)
        execution_time_limit = kwargs.pop('execution_time_limit', None)
        resource_type = kwargs.pop('resource_type', None)
        
        # 获取原始的 periodic_task 装饰器
        periodic_decorator = self.huey.periodic_task(*args, **kwargs)
        
        def decorator(fn):
            # 应用资源限制装饰器
            limited_fn = self.task_limiter.task_resource_limit(
                cpu_limit=cpu_limit,
                memory_limit=memory_limit,
                execution_time_limit=execution_time_limit,
                resource_type=resource_type
            )(fn)
            
            # 应用原始的 periodic_task 装饰器
            task_obj = periodic_decorator(limited_fn)
            
            # 保存资源配置到任务对象
            task_obj.resource_config = self.task_limiter._get_task_resource_config(
                fn.__name__, cpu_limit, memory_limit, execution_time_limit, resource_type
            )
            
            return task_obj
        
        return decorator

    def get_resource_data(self):
        """获取资源数据"""
        return self.resource_monitor.get_resource_data()

    def get_task_stats(self):
        """获取任务统计信息"""
        return self.task_limiter.get_task_stats()

    def get_alerts(self, limit=10):
        """获取告警信息"""
        return self.resource_monitor.get_alerts(limit)

    def update_config(self, **kwargs):
        """更新配置"""
        self.config.update_config(**kwargs)

    def __enter__(self):
        """上下文管理器入口"""
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器出口"""
        self.stop()
