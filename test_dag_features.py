from huey import RedisHuey
import time

# 创建Huey实例
huey = RedisHuey('test-dag', immediate=True)

# 示例1：定义DAG任务并设置依赖关系
dag_id = huey.create_dag('test-dag-1')

@huey.dag_task(dag_id='test-dag-1', priority=3, sla_level='high', task_type='cpu-intensive')
def task_a():
    print("Task A executing...")
    time.sleep(2)
    return "Result from A"

@huey.dag_task(dag_id='test-dag-1', priority=2, sla_level='medium')
def task_b():
    print("Task B executing...")
    time.sleep(1)
    return "Result from B"

@huey.dag_task(dag_id='test-dag-1', priority=1, sla_level='low')
def task_c():
    print("Task C executing...")
    time.sleep(0.5)
    return "Result from C"

# 使用depends_on方法定义依赖关系
task_b.depends_on(task_a)
task_c.depends_on(task_b)

# 示例2：带资源配额的任务
huey.resource_manager.set_group_quota('data-processing', cpu_time=10, memory_rss=100*1024*1024)  # 100MB

@huey.dag_task(dag_id='test-dag-1', group='data-processing', resource_quota={'cpu_time': 5})
def task_d():
    print("Task D executing...")
    time.sleep(3)
    return "Result from D"

task_d.depends_on(task_c)

# 验证DAG是否合法
if huey.dag_manager.validate_dag('test-dag-1'):
    print("DAG is valid (no cycles)")
else:
    print("DAG contains cycles!")

# 获取准备执行的任务
ready_tasks = huey.dag_manager.get_ready_tasks('test-dag-1')
print(f"Ready tasks: {[task.task_id for task in ready_tasks]}")

# 执行DAG任务
task_a_instance = task_a()
task_b_instance = task_b()
task_c_instance = task_c()
task_d_instance = task_d()

huey.add_task_to_dag(dag_id, task_a_instance)
huey.add_task_to_dag(dag_id, task_b_instance)
huey.add_task_to_dag(dag_id, task_c_instance)
huey.add_task_to_dag(dag_id, task_d_instance)

# 示例3：动态优先级调整
print(f"Task A initial priority: {task_a.task.priority}")
new_priority = huey.adjust_task_priority(task_a.task)
print(f"Task A new priority: {new_priority}")

# 示例4：机器学习预测
if huey.ml_model_manager.execution_time_model:
    predicted_time = huey.ml_model_manager.predict_execution_time(task_a.task)
    print(f"Predicted execution time for task A: {predicted_time:.2f}s")

if huey.ml_model_manager.failure_risk_model:
    failure_risk = huey.ml_model_manager.predict_failure_risk(task_a.task)
    print(f"Predicted failure risk for task A: {failure_risk:.2f}")

# 运行所有任务
huey.execute(task_a)

# 查看DAG状态
print(f"DAG status: {huey.dag_manager.get_dag_status('test-dag-1')}")

# 查看任务执行数据
if huey.ml_model_manager.data_store:
    print(f"Training data collected: {len(huey.ml_model_manager.data_store)} entries")

# 查看资源使用情况
print(f"System resource usage: {huey.resource_manager.get_system_resource_usage()}")