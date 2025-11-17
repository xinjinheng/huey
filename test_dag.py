from huey import Huey
from huey.dag import DAGTask

# 创建Huey实例
huey = Huey()

# 创建DAG
dag_id = huey.create_dag('test_dag')

# 定义任务
@huey.dag_task(dag_id=dag_id)
def task1():
    print("Task 1 executed")
    return 10

@huey.dag_task(dag_id=dag_id, dependencies=[task1])
def task2():
    print("Task 2 executed")
    return 20

@huey.dag_task(dag_id=dag_id, dependencies=[task1])
def task3():
    print("Task 3 executed")
    return 30

@huey.dag_task(dag_id=dag_id, dependencies=[task2, task3])
def task4():
    print("Task 4 executed")
    return 40

# 创建任务实例并添加到DAG中
task1_instance = task1()
huey.add_task_to_dag(dag_id, task1_instance)

task2_instance = task2()
huey.add_task_to_dag(dag_id, task2_instance)

task3_instance = task3()
huey.add_task_to_dag(dag_id, task3_instance)

task4_instance = task4()
huey.add_task_to_dag(dag_id, task4_instance)

# 验证DAG是否有循环依赖
is_valid = huey.validate_dag(dag_id)
print(f"DAG is valid: {is_valid}")

# 获取准备好执行的任务
ready_tasks = huey.get_ready_tasks(dag_id)
print(f"Ready tasks: {[task.task_id for task in ready_tasks]}")

# 执行任务
huey.enqueue(task1)

# 模拟任务执行完成
huey.update_task_status(dag_id, task1.task_id, 'completed', result=10)

# 再次获取准备好执行的任务
ready_tasks = huey.get_ready_tasks(dag_id)
print(f"Ready tasks after task1 completed: {[task.task_id for task in ready_tasks]}")

# 执行task2和task3
huey.enqueue(task2)
huey.enqueue(task3)

# 模拟任务执行完成
huey.update_task_status(dag_id, task2.task_id, 'completed', result=20)
huey.update_task_status(dag_id, task3.task_id, 'completed', result=30)

# 再次获取准备好执行的任务
ready_tasks = huey.get_ready_tasks(dag_id)
print(f"Ready tasks after task2 and task3 completed: {[task.task_id for task in ready_tasks]}")

# 执行task4
huey.enqueue(task4)

# 模拟任务执行完成
huey.update_task_status(dag_id, task4.task_id, 'completed', result=40)

# 获取DAG状态
dag_status = huey.get_dag_status(dag_id)
print(f"DAG status: {dag_status}")

# 测试动态优先级调整
print(f"Task1 priority: {task1.priority}")
print(f"Task2 priority: {task2.priority}")

# 设置不同的SLA等级
task1.sla_level = 'high'
task2.sla_level = 'low'

# 调整优先级
new_priority1 = huey.adjust_task_priority(task1)
new_priority2 = huey.adjust_task_priority(task2)

print(f"Task1 new priority: {new_priority1}")
print(f"Task2 new priority: {new_priority2}")