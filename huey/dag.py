import uuid
from collections import defaultdict
from huey.exceptions import ConfigurationError

class DAGTask(object):
    """
    扩展Task类以支持DAG依赖关系、资源配额和动态优先级
    """
    def __init__(self, *args, **kwargs):
        self.dependencies = kwargs.pop('dependencies', [])
        self.dependents = []  # 依赖当前任务的任务列表
        self.dag_id = kwargs.pop('dag_id', None)
        self.task_id = kwargs.pop('task_id', str(uuid.uuid4()))
        self.status = 'pending'  # pending, running, completed, failed
        self.result = None
        self.error = None
        
        # 动态优先级相关
        self.base_priority = kwargs.pop('priority', 2)
        self.priority = self.base_priority
        self.sla_level = kwargs.pop('sla_level', 'medium')  # high/medium/low
        self.deadline = kwargs.pop('deadline', None)  # 任务截止时间
        self.creation_time = time.time()
        
        # 资源配额相关
        self.resource_quota = kwargs.pop('resource_quota', {})
        self.group = kwargs.pop('group', None)  # 任务所属组
        
        # 机器学习预测相关
        self.predicted_execution_time = kwargs.pop('predicted_execution_time', None)
        self.predicted_failure_rate = kwargs.pop('predicted_failure_rate', None)
        self.task_type = kwargs.pop('task_type', None)
        self.input_size = kwargs.pop('input_size', None)
        self.execution_time = None
        self.actual_resource_usage = {}  # 实际资源使用情况
        
        # 将依赖项转换为DAGTask实例
        from huey.api import TaskWrapper
        converted_deps = []
        for dep in self.dependencies:
            if isinstance(dep, TaskWrapper):
                # 如果依赖项是TaskWrapper实例，创建一个Task实例
                converted_deps.append(dep())
            else:
                # 否则直接使用
                converted_deps.append(dep)
        self.dependencies = converted_deps
        
        super(DAGTask, self).__init__(*args, **kwargs)

    def add_dependency(self, task):
        """添加依赖任务"""
        if task not in self.dependencies:
            self.dependencies.append(task)
            task.dependents.append(self)

    def remove_dependency(self, task):
        """移除依赖任务"""
        if task in self.dependencies:
            self.dependencies.remove(task)
            task.dependents.remove(self)

    def has_unresolved_dependencies(self):
        """检查是否有未解决的依赖"""
        return any(dep.status != 'completed' for dep in self.dependencies)

class DAGManager(object):
    """
    DAG依赖图管理器
    负责DAG的创建、验证、执行和监控
    """
    def __init__(self, huey):
        self.huey = huey
        self.dags = defaultdict(dict)  # dag_id -> {task_id -> DAGTask}

    def create_dag(self, dag_id):
        """创建一个新的DAG"""
        if dag_id in self.dags:
            raise ConfigurationError(f"DAG {dag_id} already exists")
        self.dags[dag_id] = {}
        return dag_id

    def add_task_to_dag(self, dag_id, task):
        """将任务添加到DAG中"""
        if dag_id not in self.dags:
            raise ConfigurationError(f"DAG {dag_id} does not exist")
        if task.task_id in self.dags[dag_id]:
            raise ConfigurationError(f"Task {task.task_id} already exists in DAG {dag_id}")
        
        task.dag_id = dag_id
        self.dags[dag_id][task.task_id] = task

    def _detect_cycle(self, dag_id, task_id, visited, rec_stack):
        """递归检测循环依赖"""
        visited.add(task_id)
        rec_stack.add(task_id)
        
        task = self.dags[dag_id][task_id]
        for dep in task.dependencies:
            if dep.dag_id != dag_id:
                continue  # 只检查同一DAG中的依赖
            
            dep_id = dep.task_id
            if dep_id not in visited:
                if self._detect_cycle(dag_id, dep_id, visited, rec_stack):
                    return True
            elif dep_id in rec_stack:
                return True
        
        rec_stack.remove(task_id)
        return False

    def validate_dag(self, dag_id):
        """验证DAG是否有循环依赖"""
        if dag_id not in self.dags:
            raise ConfigurationError(f"DAG {dag_id} does not exist")
        
        visited = set()
        rec_stack = set()
        
        for task_id in self.dags[dag_id]:
            if task_id not in visited:
                if self._detect_cycle(dag_id, task_id, visited, rec_stack):
                    return False
        
        return True

    def get_ready_tasks(self, dag_id):
        """获取所有准备好执行的任务（依赖已完成）"""
        if dag_id not in self.dags:
            raise ConfigurationError(f"DAG {dag_id} does not exist")
        
        ready_tasks = []
        for task_id, task in self.dags[dag_id].items():
            if task.status == 'pending' and not task.has_unresolved_dependencies():
                ready_tasks.append(task)
        return ready_tasks

    def update_task_status(self, dag_id, task_id, status, result=None, error=None):
        """更新任务状态"""
        if dag_id not in self.dags or task_id not in self.dags[dag_id]:
            raise ConfigurationError(f"Task {task_id} not found in DAG {dag_id}")
        
        task = self.dags[dag_id][task_id]
        task.status = status
        task.result = result
        task.error = error
        
        # 如果任务完成，检查是否有依赖它的任务可以执行
        if status == 'completed':
            for dependent in task.dependents:
                if not dependent.has_unresolved_dependencies():
                    self.huey.enqueue(dependent)
        
        return task

    def get_dag_status(self, dag_id):
        """获取DAG的整体状态"""
        if dag_id not in self.dags:
            raise ConfigurationError(f"DAG {dag_id} does not exist")
        
        status_counts = defaultdict(int)
        for task in self.dags[dag_id].values():
            status_counts[task.status] += 1
        
        if status_counts.get('failed', 0) > 0:
            return 'failed'
        elif status_counts.get('running', 0) > 0:
            return 'running'
        elif status_counts.get('pending', 0) > 0:
            return 'pending'
        else:
            return 'completed'

    def get_task(self, dag_id, task_id):
        """获取DAG中的任务"""
        if dag_id not in self.dags or task_id not in self.dags[dag_id]:
            raise ConfigurationError(f"Task {task_id} not found in DAG {dag_id}")
        return self.dags[dag_id][task_id]

    def delete_dag(self, dag_id):
        """删除DAG"""
        if dag_id in self.dags:
            del self.dags[dag_id]

class DynamicPriorityManager(object):
    """
    动态优先级管理器
    根据实时系统负载和任务属性调整任务优先级
    """
    def __init__(self, huey, resource_manager, ml_model_manager):
        self.huey = huey
        self.resource_manager = resource_manager
        self.ml_model_manager = ml_model_manager
        self.priority_levels = [0, 1, 2, 3, 4, 5]  # 0为最低优先级，5为最高优先级
        self.load_thresholds = {
            'cpu': 80,  # CPU使用率阈值（%）
            'memory': 85,  # 内存使用率阈值（%）
            'queue_size': 100  # 队列积压阈值
        }

    def get_system_load(self):
        """获取系统负载信息（CPU、内存、队列大小）"""
        try:
            if self.huey.resource_manager is not None:
                system_resources = self.huey.resource_manager.get_system_resource_usage()
            else:
                raise AttributeError("Resource manager not available")
        except (ImportError, AttributeError):
            # 如果资源管理器不可用，返回模拟数据
            return {
                'cpu': 50,  # CPU使用率50%
                'memory': 60,  # 内存使用率60%
                'queue_size': 20  # 队列大小20
            }
        
        # 获取队列大小
        queue_size = 0
        try:
            # 假设存储后端支持获取队列大小
            if hasattr(self.huey.storage, 'queue_size'):
                queue_size = self.huey.storage.queue_size()
        except Exception:
            pass
        
        return {
            'cpu': system_resources['cpu_percent'],
            'memory': system_resources['memory_percent'],
            'queue_size': queue_size
        }

    def calculate_dynamic_priority(self, task):
        """
        根据任务属性和系统负载计算动态优先级
        核心逻辑：
        1. 基础优先级由任务自身定义
        2. 根据系统负载调整优先级
        3. 根据任务的SLA等级、截止时间、资源消耗等元数据调整优先级
        4. 根据任务的依赖关系调整优先级
        """
        if not hasattr(task, 'priority'):
            task.priority = self.default_priority
            return task.priority

        # 获取系统负载（使用resource_manager）
        load = self.resource_manager.get_system_load() if self.resource_manager is not None and hasattr(self.resource_manager, 'get_system_load') else self.get_system_load()
        new_priority = task.priority

        # 根据系统负载调整优先级
        if load['cpu'] > self.load_thresholds['cpu'] or load['memory'] > self.load_thresholds['memory']:
            # 高负载时降低优先级
            new_priority = max(new_priority - 2, self.priority_levels[0])
        elif load['cpu'] < 20 and load['memory'] < 20:
            # 低负载时提高优先级
            new_priority = min(new_priority + 2, self.priority_levels[-1])

        # 根据任务的SLA等级调整优先级
        sla_multiplier = {'low': 0, 'medium': 1, 'high': 2}
        sla_level = getattr(task, 'sla_level', 'medium')
        new_priority += sla_multiplier.get(sla_level, 1)

        # 根据任务的截止时间调整优先级
        deadline = getattr(task, 'deadline', None)
        if deadline:
            time_until_deadline = (deadline - datetime.now().timestamp()) / 3600  # 转换为小时
            if time_until_deadline < 1:
                # 即将到期的任务优先级提高2级
                new_priority += 2
            elif time_until_deadline < 6:
                # 6小时内到期的任务优先级提高1级
                new_priority += 1

        # 根据任务的资源消耗调整优先级
        resource_quota = getattr(task, 'resource_quota', None)
        if resource_quota:
            cpu_time = resource_quota.get('cpu_time', 0)
            memory_rss = resource_quota.get('memory_rss', 0)
            if cpu_time > 300 or memory_rss > 500 * 1024 * 1024:  # CPU时间超过5分钟或内存超过500MB
                # 资源消耗大的任务优先级降低1级
                new_priority -= 1

        # 根据任务的依赖关系调整优先级
        dependencies = getattr(task, 'dependencies', [])
        if dependencies:
            # 有依赖的任务优先级提高1级，以确保依赖链的完成
            new_priority += 1

        # 使用ml_model_manager获取任务特征并调整优先级
        if self.ml_model_manager is not None and hasattr(self.ml_model_manager, 'predict_task_priority'):
            task_features = {
                'priority': new_priority,
                'sla_level': sla_level,
                'deadline': deadline,
                'resource_quota': resource_quota,
                'dependencies_count': len(dependencies),
                'load': load
            }
            predicted_priority = self.ml_model_manager.predict_task_priority(task_features)
            new_priority = max(min(predicted_priority, self.priority_levels[-1]), self.priority_levels[0])

        # 确保优先级在有效范围内
        new_priority = max(new_priority, self.priority_levels[0])
        new_priority = min(new_priority, self.priority_levels[-1])

        return new_priority

    def adjust_task_priority(self, task):
        """调整任务优先级"""
        new_priority = self.calculate_dynamic_priority(task)
        task.priority = new_priority
        return new_priority

    def reorder_queue(self):
        """根据动态优先级重新排序队列"""
        try:
            tasks = self.huey.storage.get_pending_tasks()  # 假设存储后端支持获取待处理任务
            if not tasks:
                return
        except Exception:
            return
        
        # 根据动态优先级重新排序任务
        for task in tasks:
            self.adjust_task_priority(task)
        
        # 根据优先级排序任务
        tasks.sort(key=lambda t: t.priority, reverse=True)
        
        # 将重新排序后的任务放回队列
        try:
            if hasattr(self.huey.storage, 'requeue_tasks'):
                self.huey.storage.requeue_tasks(tasks)
        except Exception:
            pass