import psutil
import time
import threading
import weakref
from collections import defaultdict
from huey.exceptions import ConfigurationError

class ResourceQuotaExceeded(Exception):
    """任务超出资源配额时抛出的异常"""
    pass

class ResourceUsageTracker(object):
    """资源使用情况跟踪器"""
    def __init__(self, task, interval=0.5):
        self.task = weakref.ref(task)
        self.interval = interval
        self.running = False
        self.thread = None
        self.usage_data = []
        
        # CPU和内存使用情况
        self.start_cpu_time = 0
        self.start_memory_rss = 0
        self.max_memory_rss = 0
        
        # 网络使用情况
        self.start_net_io = (0, 0)  # (bytes sent, bytes received)
        self.current_net_io = (0, 0)
    
    def start(self):
        """开始跟踪资源使用情况"""
        if self.running:
            return
        
        self.running = True
        self.start_cpu_time = time.process_time()
        
        try:
            process = psutil.Process()
            self.start_memory_rss = process.memory_info().rss
            self.max_memory_rss = self.start_memory_rss
            
            net_io = psutil.net_io_counters()
            self.start_net_io = (net_io.bytes_sent, net_io.bytes_recv)
            self.current_net_io = self.start_net_io
        except psutil.NoSuchProcess:
            pass
        
        self.thread = threading.Thread(target=self._track_usage, daemon=True)
        self.thread.start()
    
    def _track_usage(self):
        """跟踪资源使用情况的线程函数"""
        while self.running:
            try:
                usage = self._get_current_usage()
                self.usage_data.append(usage)
                time.sleep(self.interval)
            except Exception:
                break
    
    def _get_current_usage(self):
        """获取当前资源使用情况"""
        current_time = time.time()
        process_time = time.process_time() - self.start_cpu_time
        
        memory_rss = 0
        net_sent = 0
        net_recv = 0
        
        try:
            process = psutil.Process()
            mem_info = process.memory_info()
            memory_rss = mem_info.rss
            
            if memory_rss > self.max_memory_rss:
                self.max_memory_rss = memory_rss
            
            net_io = psutil.net_io_counters()
            net_sent = net_io.bytes_sent - self.start_net_io[0]
            net_recv = net_io.bytes_recv - self.start_net_io[1]
            self.current_net_io = (net_sent, net_recv)
        except psutil.NoSuchProcess:
            pass
        
        return {
            'timestamp': current_time,
            'cpu_time': process_time,
            'memory_rss': memory_rss,
            'net_sent': net_sent,
            'net_recv': net_recv
        }
    
    def stop(self):
        """停止跟踪资源使用情况"""
        if not self.running:
            return
        
        self.running = False
        if self.thread:
            self.thread.join(timeout=1.0)
        
        # 记录最终使用情况
        final_usage = self._get_current_usage()
        if final_usage:
            self.usage_data.append(final_usage)
    
    def get_usage(self):
        """获取完整的资源使用情况"""
        return self.usage_data
    
    def get_current_usage(self):
        """获取当前资源使用情况"""
        if self.running:
            return self.usage_data[-1] if self.usage_data else {}
        return self._get_current_usage()

class ResourceManager(object):
    """资源管理器，负责任务的资源配额管理和隔离"""
    def __init__(self, huey):
        self.huey = huey
        self.group_quota = defaultdict(dict)  # group_name -> quota_dict
        self.group_usage = defaultdict(dict)  # group_name -> usage_dict
        self.task_tracker = weakref.WeakValueDictionary()  # task_id -> ResourceUsageTracker
        self._lock = threading.Lock()
    
    def set_group_quota(self, group_name, **quota):
        """为任务组设置资源配额"""
        self.group_quota[group_name] = quota
    
    def get_group_quota(self, group_name):
        """获取任务组的资源配额"""
        return self.group_quota.get(group_name, {})
    
    def _check_quota(self, task, usage):
        """检查任务是否超出配额"""
        task_quota = task.resource_quota or {}
        group = task.group
        
        # 检查任务级配额
        if 'cpu_time' in task_quota and usage['cpu_time'] > task_quota['cpu_time']:
            raise ResourceQuotaExceeded(f"Task {task.task_id} exceeded CPU time quota: {usage['cpu_time']:.2f}s > {task_quota['cpu_time']}s")
        
        if 'memory_rss' in task_quota and usage['memory_rss'] > task_quota['memory_rss']:
            raise ResourceQuotaExceeded(f"Task {task.task_id} exceeded memory quota: {usage['memory_rss']/1024/1024:.2f}MB > {task_quota['memory_rss']/1024/1024:.2f}MB")
        
        if 'net_bandwidth' in task_quota:
            net_speed = (usage['net_sent'] + usage['net_recv']) / (usage['timestamp'] - task.creation_time) if (usage['timestamp'] - task.creation_time) > 0 else 0
            if net_speed > task_quota['net_bandwidth']:
                raise ResourceQuotaExceeded(f"Task {task.task_id} exceeded network bandwidth quota: {net_speed/1024:.2f}KB/s > {task_quota['net_bandwidth']/1024:.2f}KB/s")
        
        # 检查组级配额
        if group and group in self.group_quota:
            group_quota = self.group_quota[group]
            group_usage = self.group_usage.get(group, {})
            
            if 'cpu_time' in group_quota and group_usage.get('cpu_time', 0) + usage['cpu_time'] > group_quota['cpu_time']:
                raise ResourceQuotaExceeded(f"Group {group} exceeded CPU time quota: {group_usage.get('cpu_time', 0) + usage['cpu_time']:.2f}s > {group_quota['cpu_time']}s")
            
            if 'memory_rss' in group_quota and group_usage.get('memory_rss', 0) + usage['memory_rss'] > group_quota['memory_rss']:
                raise ResourceQuotaExceeded(f"Group {group} exceeded memory quota")
        
        return True
    
    def start_task_monitoring(self, task):
        """开始监控任务的资源使用情况"""
        tracker = ResourceUsageTracker(task)
        tracker.start()
        self.task_tracker[task.task_id] = tracker
        return tracker
    
    def stop_task_monitoring(self, task):
        """停止监控任务的资源使用情况"""
        tracker = self.task_tracker.get(task.task_id)
        if tracker:
            tracker.stop()
            # 保存实际资源使用情况
            task.actual_resource_usage = tracker.get_usage()[-1] if tracker.get_usage() else {}
            task.execution_time = task.actual_resource_usage.get('cpu_time', 0)
    
    def check_task_quota(self, task):
        """检查任务是否超出资源配额"""
        tracker = self.task_tracker.get(task.task_id)
        if not tracker:
            return True
        
        current_usage = tracker.get_current_usage()
        if not current_usage:
            return True
        
        try:
            return self._check_quota(task, current_usage)
        except ResourceQuotaExceeded:
            # 更新任务状态为失败
            if hasattr(task, 'dag_id') and task.dag_id:
                self.huey.dag_manager.update_task_status(task.dag_id, task.task_id, 'failed', error='Resource quota exceeded')
            raise
    
    def get_system_resource_usage(self):
        """获取系统级资源使用情况"""
        cpu_percent = psutil.cpu_percent()
        mem_percent = psutil.virtual_memory().percent
        disk_percent = psutil.disk_usage('/').percent
        
        net_io = psutil.net_io_counters()
        
        return {
            'cpu_percent': cpu_percent,
            'memory_percent': mem_percent,
            'disk_percent': disk_percent,
            'net_sent': net_io.bytes_sent,
            'net_recv': net_io.bytes_recv
        }