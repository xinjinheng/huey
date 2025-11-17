from huey import Huey
import time
from datetime import datetime, timedelta

# 创建一个Huey实例，默认启用所有新功能
huey = Huey('test', enable_dag=True, enable_dynamic_priority=True, enable_resources=True, enable_ml_predictions=True, enable_smart_scheduler=True)

print('Huey实例创建成功')
print(f'启用DAG管理: {huey.dag_manager is not None}')
print(f'启用动态优先级: {huey.priority_manager is not None}')
print(f'启用资源管理: {huey.resource_manager is not None}')
print(f'启用机器学习预测: {huey.ml_model_manager is not None}')
print(f'启用智能调度: {huey.smart_scheduler is not None}')

# 创建一个简单任务
huey.task()
def test_task():
    return 'test'

# 创建一个带优先级和SLA的任务
@huey.task(priority=5, sla_level='high')
def important_task():
    time.sleep(1)
    return 'important'

print('\n任务创建成功')
print(f'测试任务: {test_task}')
print(f'重要任务: {important_task}')
print(f'重要任务优先级: {important_task.priority}')
print(f'重要任务SLA级别: {important_task.sla_level}')

# 测试动态优先级调整
if huey.priority_manager:
    print('\n测试动态优先级调整...')
    # 模拟任务
    task = important_task
    task.deadline = (datetime.now() + timedelta(hours=1)).timestamp()
    task.resource_quota = {'cpu': 0.5, 'memory': 512}
    
    # 计算动态优先级
    dynamic_priority = huey.priority_manager.calculate_dynamic_priority(task)
    print(f'原始优先级: {task.priority}')
    print(f'动态优先级: {dynamic_priority}')

print('\n所有测试完成')