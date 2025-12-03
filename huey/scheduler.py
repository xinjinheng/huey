import logging
import threading
import time
from typing import Dict, List, Optional, Tuple
from datetime import datetime

from huey.monitoring import ResourceMonitor, TaskResourceLimit

logger = logging.getLogger('huey.scheduler')

class NodeInfo:
    """
    节点信息类，用于存储节点的资源状态和任务信息
    """
    def __init__(self, node_id: str, monitor: ResourceMonitor):
        self.node_id = node_id
        self.monitor = monitor
        self.active_tasks: List[str] = []  # 正在执行的任务ID列表
        self.pending_tasks: List[str] = []  # 待执行的任务ID列表
        self.max_concurrent_tasks: int = 10  # 最大并发任务数
        
    def can_accept_task(self, resource_limit: TaskResourceLimit) -> Tuple[bool, str]:
        """检查节点是否可以接受新任务"""
        # 检查并发任务数
        if len(self.active_tasks) >= self.max_concurrent_tasks:
            return False, "节点并发任务数已达上限"
            
        # 检查资源限制
        available, message = resource_limit.check_resource_availability(self.monitor)
        if not available:
            return False, message
            
        return True, "节点可以接受任务"
        
    def add_active_task(self, task_id: str):
        """添加正在执行的任务"""
        self.active_tasks.append(task_id)
        
    def remove_active_task(self, task_id: str):
        """移除正在执行的任务"""
        if task_id in self.active_tasks:
            self.active_tasks.remove(task_id)
            
    def add_pending_task(self, task_id: str):
        """添加待执行的任务"""
        self.pending_tasks.append(task_id)
        
    def remove_pending_task(self, task_id: str):
        """移除待执行的任务"""
        if task_id in self.pending_tasks:
            self.pending_tasks.remove(task_id)
            
    def get_load_score(self) -> float:
        """计算节点负载分数，分数越低负载越低"""
        resources = self.monitor.get_current_resources()
        
        # CPU和内存权重各占40%
        cpu_score = resources.get('cpu', 0) * 0.4
        memory_score = resources.get('memory', 0) * 0.4
        
        # 并发任务数权重占20%
        task_score = (len(self.active_tasks) / self.max_concurrent_tasks) * 20
        
        return cpu_score + memory_score + task_score

class DynamicScheduler:
    """
    动态调度器，基于节点资源状态实现任务智能分配
    """
    def __init__(self, huey_instance):
        self.huey = huey_instance
        self.nodes: Dict[str, NodeInfo] = {}  # 节点信息字典
        self._lock = threading.Lock()
        self._scheduling_logs: List[Dict] = []
        self._max_logs = 1000  # 最大日志记录数
        
    def register_node(self, node_id: str, monitor: ResourceMonitor, max_concurrent_tasks: int = 10):
        """注册节点"""
        with self._lock:
            if node_id in self.nodes:
                logger.warning(f"Node {node_id} is already registered")
                return
                
            node_info = NodeInfo(node_id, monitor)
            node_info.max_concurrent_tasks = max_concurrent_tasks
            self.nodes[node_id] = node_info
            logger.info(f"Node {node_id} registered successfully")
            
    def unregister_node(self, node_id: str):
        """注销节点"""
        with self._lock:
            if node_id in self.nodes:
                del self.nodes[node_id]
                logger.info(f"Node {node_id} unregistered successfully")
            else:
                logger.warning(f"Node {node_id} not found")
                
    def select_best_node(self, resource_limit: TaskResourceLimit) -> Tuple[Optional[str], str]:
        """选择最佳节点执行任务"""
        with self._lock:
            if not self.nodes:
                return None, "没有可用节点"
                
            # 筛选可以接受任务的节点
            available_nodes = []
            for node_id, node_info in self.nodes.items():
                can_accept, message = node_info.can_accept_task(resource_limit)
                if can_accept:
                    available_nodes.append((node_id, node_info))
                    
            if not available_nodes:
                return None, "没有可用节点满足资源要求"
                
            # 选择负载最低的节点
            best_node_id, best_node_info = min(available_nodes, key=lambda x: x[1].get_load_score())
            
            return best_node_id, f"选择节点 {best_node_id} (负载分数: {best_node_info.get_load_score():.2f})"
            
    def assign_task(self, task_id: str, resource_limit: TaskResourceLimit) -> Tuple[Optional[str], str]:
        """分配任务到节点"""
        node_id, message = self.select_best_node(resource_limit)
        
        if node_id:
            with self._lock:
                self.nodes[node_id].add_active_task(task_id)
                self._log_scheduling(task_id, node_id, resource_limit)
                
        return node_id, message
        
    def complete_task(self, task_id: str, node_id: str):
        """任务完成"""
        with self._lock:
            if node_id in self.nodes:
                self.nodes[node_id].remove_active_task(task_id)
                logger.debug(f"Task {task_id} completed on node {node_id}")
            else:
                logger.warning(f"Node {node_id} not found when completing task {task_id}")
                
    def migrate_task(self, task_id: str, from_node_id: str, to_node_id: str) -> bool:
        """迁移任务到其他节点"""
        with self._lock:
            if from_node_id not in self.nodes or to_node_id not in self.nodes:
                logger.error(f"Node not found for task migration: {from_node_id} -> {to_node_id}")
                return False
                
            # 从源节点移除任务
            self.nodes[from_node_id].remove_active_task(task_id)
            
            # 添加到目标节点
            self.nodes[to_node_id].add_active_task(task_id)
            
            logger.info(f"Task {task_id} migrated from node {from_node_id} to {to_node_id}")
            self._log_migration(task_id, from_node_id, to_node_id)
            
            return True
            
    def check_task_migration_needed(self) -> List[Tuple[str, str, str]]:
        """检查是否需要迁移任务"""
        with self._lock:
            if not self.nodes:
                return []
                
            migration_candidates = []
            
            # 找出过载节点和空闲节点
            overload_nodes = []
            idle_nodes = []
            
            for node_id, node_info in self.nodes.items():
                if node_info.monitor.health_status == "overload":
                    overload_nodes.append((node_id, node_info))
                elif node_info.monitor.health_status == "idle":
                    idle_nodes.append((node_id, node_info))
                    
            if not overload_nodes or not idle_nodes:
                return []
                
            # 为每个过载节点的任务寻找迁移目标
            for from_node_id, from_node_info in overload_nodes:
                for task_id in from_node_info.active_tasks:
                    # 假设任务使用默认资源限制
                    resource_limit = TaskResourceLimit()
                    
                    # 寻找可以接受该任务的空闲节点
                    for to_node_id, to_node_info in idle_nodes:
                        can_accept, _ = to_node_info.can_accept_task(resource_limit)
                        if can_accept:
                            migration_candidates.append((task_id, from_node_id, to_node_id))
                            break
                            
            return migration_candidates
            
    def _log_scheduling(self, task_id: str, node_id: str, resource_limit: TaskResourceLimit):
        """记录调度日志"""
        log_entry = {
            'timestamp': datetime.now().isoformat(),
            'task_id': task_id,
            'node_id': node_id,
            'action': 'assign',
            'resource_limit': {
                'cpu_limit': resource_limit.cpu_limit,
                'memory_limit': resource_limit.memory_limit,
                'time_limit': resource_limit.time_limit,
                'io_limit': resource_limit.io_limit
            }
        }
        
        self._scheduling_logs.append(log_entry)
        if len(self._scheduling_logs) > self._max_logs:
            self._scheduling_logs.pop(0)
            
    def _log_migration(self, task_id: str, from_node_id: str, to_node_id: str):
        """记录迁移日志"""
        log_entry = {
            'timestamp': datetime.now().isoformat(),
            'task_id': task_id,
            'from_node_id': from_node_id,
            'to_node_id': to_node_id,
            'action': 'migrate'
        }
        
        self._scheduling_logs.append(log_entry)
        if len(self._scheduling_logs) > self._max_logs:
            self._scheduling_logs.pop(0)
            
    def get_scheduling_logs(self, limit: int = 100) -> List[Dict]:
        """获取调度日志"""
        with self._lock:
            return self._scheduling_logs[-limit:]
            
    def get_node_status(self) -> Dict[str, Dict]:
        """获取所有节点的状态"""
        with self._lock:
            status = {}
            for node_id, node_info in self.nodes.items():
                resources = node_info.monitor.get_current_resources()
                status[node_id] = {
                    'health_status': resources['health_status'],
                    'cpu_usage': resources.get('cpu', 0),
                    'memory_usage': resources.get('memory', 0),
                    'active_tasks': len(node_info.active_tasks),
                    'pending_tasks': len(node_info.pending_tasks),
                    'max_concurrent_tasks': node_info.max_concurrent_tasks,
                    'load_score': node_info.get_load_score()
                }
            return status
            
    def run_migration_check(self):
        """运行任务迁移检查"""
        candidates = self.check_task_migration_needed()
        
        for task_id, from_node_id, to_node_id in candidates:
            try:
                self.migrate_task(task_id, from_node_id, to_node_id)
            except Exception as e:
                logger.error(f"Failed to migrate task {task_id}: {e}")
                
        return len(candidates)

class TaskResourceManager:
    """
    任务资源管理器，负责任务执行前的资源预检查
    """
    def __init__(self, scheduler: DynamicScheduler):
        self.scheduler = scheduler
        
    def pre_check_task(self, task_id: str, resource_limit: TaskResourceLimit) -> Tuple[bool, str]:
        """任务执行前的资源预检查"""
        # 检查是否有可用节点
        node_id, message = self.scheduler.select_best_node(resource_limit)
        
        if not node_id:
            return False, message
            
        return True, f"资源预检查通过，推荐节点: {node_id}"
        
    def enforce_resource_limits(self, task_id: str, node_id: str, resource_limit: TaskResourceLimit) -> Tuple[bool, str]:
        """强制实施资源限制"""
        # 这里可以实现更严格的资源限制逻辑
        # 比如使用系统级别的资源限制（如ulimit、cgroup等）
        
        # 简化实现：检查节点当前资源是否仍满足要求
        with self.scheduler._lock:
            if node_id not in self.scheduler.nodes:
                return False, "节点不存在"
                
            node_info = self.scheduler.nodes[node_id]
            can_accept, message = node_info.can_accept_task(resource_limit)
            
            return can_accept, message
