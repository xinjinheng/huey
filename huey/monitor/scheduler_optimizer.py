import threading
import time
from collections import defaultdict, deque


class SchedulerOptimizer:
    """动态调度优化模块，基于节点资源状态实现任务智能分配和动态调度"""

    def __init__(self, config, resource_monitor, task_limiter):
        self.config = config
        self.resource_monitor = resource_monitor
        self.task_limiter = task_limiter
        self.is_running = False
        self.optimizer_thread = None
        
        # 节点资源状态缓存（用于分布式环境）
        self.node_resource_cache = defaultdict(dict)
        
        # 任务调度决策日志
        self.scheduling_logs = deque(maxlen=1000)
        
        # 任务迁移队列
        self.migration_queue = deque(maxlen=100)

    def start(self):
        """启动调度优化器"""
        if self.is_running:
            return
            
        self.is_running = True
        self.optimizer_thread = threading.Thread(target=self._optimize_scheduling, daemon=True)
        self.optimizer_thread.start()

    def stop(self):
        """停止调度优化器"""
        self.is_running = False
        if self.optimizer_thread:
            self.optimizer_thread.join(timeout=5)

    def _optimize_scheduling(self):
        """定期优化任务调度"""
        while self.is_running:
            try:
                # 执行调度优化
                self._perform_scheduling_optimization()
                
                # 检查任务迁移需求
                self._check_task_migration()
                
                # 清理过期的节点资源缓存
                self._cleanup_node_cache()
                
            except Exception as e:
                self.resource_monitor._add_alert('scheduler_optimization_error', 
                                                f"调度优化失败: {str(e)}")
            
            # 等待下一次优化
            time.sleep(self.config.aggregate_interval)

    def _perform_scheduling_optimization(self):
        """执行调度优化逻辑"""
        # 获取当前节点资源状态
        current_node_status = self.resource_monitor.get_node_status()
        current_resource_data = self.resource_monitor.get_resource_data()
        
        # 更新本地节点资源缓存
        self.node_resource_cache[self.config.node_id] = {
            'timestamp': time.time(),
            'status': current_node_status.value,
            'resource_data': current_resource_data,
            'task_stats': self.task_limiter.get_task_stats()
        }
        
        # TODO: 在分布式环境中，需要从共享存储中获取其他节点的资源状态
        # 这里简化为仅考虑本地节点
        
        # 基于资源状态调整任务优先级和调度策略
        self._adjust_task_priorities()
        
        # 记录调度决策
        self._log_scheduling_decision('optimization_performed', {
            'node_id': self.config.node_id,
            'status': current_node_status.value,
            'cpu_usage': current_resource_data['cpu_usage'],
            'memory_usage': current_resource_data['memory_usage'],
            'running_tasks': self.task_limiter.get_task_stats()['running_tasks']
        })

    def _check_task_migration(self):
        """检查任务迁移需求"""
        current_node_status = self.resource_monitor.get_node_status()
        
        # 如果节点过载，检查是否需要迁移任务
        if current_node_status == 'overloaded':
            running_tasks = self.task_limiter.get_running_tasks()
            
            # 找出可以迁移的任务（低优先级、长时间运行等）
            migratable_tasks = self._select_migratable_tasks(running_tasks)
            
            for task_id, (start_time, resource_config) in migratable_tasks.items():
                # 尝试迁移任务到其他节点
                target_node = self._find_best_target_node(resource_config)
                
                if target_node:
                    self._migrate_task(task_id, target_node)
                    self._log_scheduling_decision('task_migrated', {
                        'task_id': task_id,
                        'from_node': self.config.node_id,
                        'to_node': target_node,
                        'reason': 'node_overloaded'
                    })

    def _select_migratable_tasks(self, running_tasks, max_migrate=2):
        """选择可以迁移的任务"""
        migratable = {}
        
        # 按任务运行时间排序，优先迁移运行时间长的任务
        sorted_tasks = sorted(running_tasks.items(), 
                            key=lambda x: time.time() - x[1][0], 
                            reverse=True)
        
        # 选择低优先级任务进行迁移
        for task_id, (start_time, resource_config) in sorted_tasks:
            # 检查任务是否可以迁移（根据配置）
            if self._is_task_migratable(resource_config):
                migratable[task_id] = (start_time, resource_config)
                
                if len(migratable) >= max_migrate:
                    break
        
        return migratable

    def _is_task_migratable(self, resource_config):
        """检查任务是否可以迁移"""
        # 这里可以根据任务配置判断是否可以迁移
        # 简化实现：所有任务都可以迁移
        return True

    def _find_best_target_node(self, resource_config):
        """找到最适合迁移任务的目标节点"""
        best_node = None
        best_score = 0
        
        # 遍历所有节点，找到资源充足的节点
        for node_id, node_info in self.node_resource_cache.items():
            # 跳过当前节点
            if node_id == self.config.node_id:
                continue
            
            # 检查节点是否活跃
            if time.time() - node_info['timestamp'] > 60:  # 超过 60 秒未更新视为不活跃
                continue
            
            # 检查节点状态
            if node_info['status'] in ['overloaded', 'down']:
                continue
            
            # 检查节点是否可以接受该任务
            if self._can_node_accept_task(node_info, resource_config):
                # 计算节点适合度分数
                score = self._calculate_node_fitness(node_info, resource_config)
                
                if score > best_score:
                    best_score = score
                    best_node = node_id
        
        return best_node

    def _can_node_accept_task(self, node_info, resource_config):
        """检查节点是否可以接受任务"""
        # 检查节点并发数
        if node_info['task_stats']['running_tasks'] >= node_info['task_stats']['max_concurrency']:
            return False
        
        # 检查 CPU 资源
        if resource_config['cpu_limit'] > 0:
            current_cpu = node_info['resource_data']['cpu_usage']
            if current_cpu + (resource_config['cpu_limit'] * 10) > self.config.cpu_threshold:
                return False
        
        # 检查内存资源
        if resource_config['memory_limit'] > 0:
            current_memory = node_info['resource_data']['memory_usage']
            if current_memory + (resource_config['memory_limit'] / 10) > self.config.memory_threshold:
                return False
        
        return True

    def _calculate_node_fitness(self, node_info, resource_config):
        """计算节点适合度分数"""
        score = 0
        
        # CPU 资源充足度分数
        cpu_usage = node_info['resource_data']['cpu_usage']
        cpu_available = 100 - cpu_usage
        score += cpu_available * 0.4
        
        # 内存资源充足度分数
        memory_usage = node_info['resource_data']['memory_usage']
        memory_available = 100 - memory_usage
        score += memory_available * 0.4
        
        # 节点空闲度分数
        task_load = node_info['task_stats']['running_tasks'] / node_info['task_stats']['max_concurrency'] if node_info['task_stats']['max_concurrency'] > 0 else 0
        score += (1 - task_load) * 20
        
        return score

    def _migrate_task(self, task_id, target_node):
        """迁移任务到目标节点"""
        # TODO: 实现任务迁移逻辑
        # 这需要在分布式环境中实现，包括：
        # 1. 暂停源节点上的任务
        # 2. 将任务状态保存到共享存储
        # 3. 通知目标节点执行任务
        # 4. 清理源节点上的任务
        
        # 简化实现：仅记录迁移尝试
        self.migration_queue.append({
            'timestamp': time.time(),
            'task_id': task_id,
            'from_node': self.config.node_id,
            'to_node': target_node,
            'status': 'attempted'
        })
        
        print(f"尝试迁移任务 {task_id} 从节点 {self.config.node_id} 到节点 {target_node}")

    def _adjust_task_priorities(self):
        """调整任务优先级"""
        # TODO: 实现任务优先级调整逻辑
        # 基于节点资源状态和任务类型调整任务队列中的任务优先级
        # 例如：当节点过载时，提高高优先级任务的优先级，降低低优先级任务的优先级
        pass

    def _cleanup_node_cache(self):
        """清理过期的节点资源缓存"""
        current_time = time.time()
        expired_nodes = []
        
        for node_id, node_info in self.node_resource_cache.items():
            if current_time - node_info['timestamp'] > 300:  # 清理 5 分钟未更新的节点
                expired_nodes.append(node_id)
        
        for node_id in expired_nodes:
            del self.node_resource_cache[node_id]
            self._log_scheduling_decision('node_cache_cleaned', {
                'node_id': node_id,
                'reason': 'cache_expired'
            })

    def _log_scheduling_decision(self, decision_type, details):
        """记录调度决策日志"""
        log_entry = {
            'timestamp': time.time(),
            'type': decision_type,
            'node_id': self.config.node_id,
            'details': details
        }
        self.scheduling_logs.append(log_entry)

    def get_best_node_for_task(self, resource_config):
        """为任务选择最佳节点"""
        # 首先检查本地节点是否可以接受任务
        if self.task_limiter.can_accept_task(resource_config):
            return self.config.node_id
        
        # 否则查找其他节点
        return self._find_best_target_node(resource_config)

    def update_node_resource_info(self, node_id, resource_info):
        """更新节点资源信息（用于分布式环境）"""
        self.node_resource_cache[node_id] = {
            'timestamp': time.time(),
            'status': resource_info.get('status', 'normal'),
            'resource_data': resource_info.get('resource_data', {}),
            'task_stats': resource_info.get('task_stats', {})
        }

    def get_scheduling_logs(self, limit=50):
        """获取调度决策日志"""
        return list(self.scheduling_logs)[-limit:]

    def get_node_resource_cache(self):
        """获取节点资源缓存"""
        return dict(self.node_resource_cache)

    def get_migration_queue(self):
        """获取任务迁移队列"""
        return list(self.migration_queue)
