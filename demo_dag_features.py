#!/usr/bin/env python3
"""
演示DAG、动态优先级、资源管理和机器学习预测功能
"""

from huey import MemoryHuey
import time
import datetime

# 创建Huey实例，使用内存存储
huey = MemoryHuey('test-dag', immediate=True)

# 定义DAG任务
@huey.dag_task(priority=3, sla_level='high', resource_quota={'cpu_time': 300, 'memory_rss': 500*1024*1024})
def task_a(x, y):
    """任务A：计算x + y"""
    print(f"Task A executing: {x} + {y} = {x+y}")
    time.sleep(1)  # 模拟执行时间
    return x + y

@huey.dag_task(priority=2, sla_level='medium', resource_quota={'cpu_time': 200, 'memory_rss': 300*1024*1024})
def task_b(result_a):
    """任务B：接收任务A的结果，计算平方"""
    print(f"Task B executing: {result_a}^2 = {result_a**2}")
    time.sleep(0.5)  # 模拟执行时间
    return result_a ** 2

@huey.dag_task(priority=1, sla_level='low', resource_quota={'cpu_time': 100, 'memory_rss': 100*1024*1024})
def task_c(result_b):
    """任务C：接收任务B的结果，计算立方"""
    print(f"Task C executing: {result_b}^3 = {result_b**3}")
    time.sleep(0.2)  # 模拟执行时间
    return result_b ** 3

# 定义带截止时间的任务
@huey.dag_task(priority=2, sla_level='medium', deadline=datetime.datetime.now().timestamp() + 3600)  # 1小时后截止
def task_d(data):
    """任务D：处理数据"""
    print(f"Task D executing with data: {data}")
    time.sleep(0.8)  # 模拟执行时间
    return f"Processed: {data}"

def main():
    print("="*50)
    print("Huey DAG & Advanced Features Demo")
    print("="*50)
    
    # 创建DAG
    dag_id = huey.create_dag('test-dag')
    print(f"Created DAG with ID: {dag_id}")
    
    # 创建任务实例
    task_a_instance = task_a(2, 3)
    task_b_instance = task_b(task_a_instance)
    task_c_instance = task_c(task_b_instance)
    task_d_instance = task_d("test data")
    
    # 设置任务依赖
    task_b_instance.depends_on(task_a_instance)
    task_c_instance.depends_on(task_b_instance)
    
    # 将任务添加到DAG
    huey.add_task_to_dag(dag_id, task_a_instance)
    huey.add_task_to_dag(dag_id, task_b_instance)
    huey.add_task_to_dag(dag_id, task_c_instance)
    huey.add_task_to_dag(dag_id, task_d_instance)
    
    # 验证DAG
    is_valid = huey.validate_dag(dag_id)
    print(f"DAG validation: {'Valid' if is_valid else 'Invalid (contains cycles)'}")
    
    # 获取准备好执行的任务
    ready_tasks = huey.get_ready_tasks(dag_id)
    print(f"Ready tasks: {[task.task_id for task in ready_tasks]}")
    
    # 动态调整任务优先级
    print(f"Task A initial priority: {task_a_instance.priority}")
    new_priority = huey.adjust_task_priority(task_a_instance)
    print(f"Task A new priority: {new_priority}")
    
    print(f"Task D initial priority: {task_d_instance.priority}")
    new_priority = huey.adjust_task_priority(task_d_instance)
    print(f"Task D new priority: {new_priority}")
    
    # 重新排序队列
    huey.reorder_queue()
    
    # 设置资源配额
    huey.resource_manager.set_group_quota('default', cpu_time=1000, memory_rss=2*1024*1024*1024)
    
    # 获取系统资源使用情况
    resource_usage = huey.resource_manager.get_system_resource_usage()
    print(f"System resource usage: {resource_usage}")
    
    # 使用机器学习模型预测任务执行时间
    if hasattr(huey.ml_model_manager, 'predict_execution_time'):
        try:
            predicted_time = huey.ml_model_manager.predict_execution_time(task_a_instance)
            print(f"Predicted execution time for task A: {predicted_time:.2f}s")
        except Exception as e:
            print(f"Cannot predict execution time: {e}")
    
    # 预测任务失败风险
    if hasattr(huey.ml_model_manager, 'predict_failure_risk'):
        try:
            failure_risk = huey.ml_model_manager.predict_failure_risk(task_b_instance)
            print(f"Predicted failure risk for task B: {failure_risk:.2f}%")
        except Exception as e:
            print(f"Cannot predict failure risk: {e}")
    
    # 使用智能调度策略
    print("Applying smart scheduling...")
    if hasattr(huey.smart_scheduler, 'optimize_scheduling'):
        try:
            optimized_tasks = huey.smart_scheduler.optimize_scheduling(dag_id)
            print(f"Optimized task order: {[task.task_id for task in optimized_tasks]}")
        except Exception as e:
            print(f"Cannot apply smart scheduling: {e}")
    
    print("="*50)
    print("Demo completed!")
    print("="*50)

if __name__ == "__main__":
    main()