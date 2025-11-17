#!/usr/bin/env python3
"""
测试所有高级功能的协同工作
"""

from huey import MemoryHuey
import time
import datetime

# 创建Huey实例，使用内存存储
huey = MemoryHuey('test-all-features', immediate=True)

# 定义不同类型的任务
@huey.dag_task(priority=5, sla_level='high', group='critical', resource_quota={'cpu_time': 500, 'memory_rss': 1000*1024*1024})
def task_critical(data):
    """关键任务：高优先级，高资源消耗"""
    print(f"Critical task executing with data: {data}")
    time.sleep(2.0)  # 模拟长执行时间
    return f"Critical result: {data}"

@huey.dag_task(priority=3, sla_level='medium', group='normal', resource_quota={'cpu_time': 200, 'memory_rss': 500*1024*1024})
def task_normal(data):
    """普通任务：中等优先级"""
    print(f"Normal task executing with data: {data}")
    time.sleep(1.0)  # 模拟中等执行时间
    return f"Normal result: {data}"

@huey.dag_task(priority=1, sla_level='low', group='background', resource_quota={'cpu_time': 100, 'memory_rss': 100*1024*1024})
def task_background(data):
    """后台任务：低优先级"""
    print(f"Background task executing with data: {data}")
    time.sleep(0.5)  # 模拟短执行时间
    return f"Background result: {data}"

def main():
    print("="*50)
    print("Huey All Features Integration Test")
    print("="*50)
    
    # =========================
    # 1. DAG任务定义与依赖管理
    # =========================
    print("1. Setting up DAG tasks and dependencies...")
    
    # 创建任务实例
    task_critical_instance = task_critical("critical_data")
    task_normal_instance = task_normal("normal_data")
    task_background_instance = task_background("background_data")
    
    # 设置依赖关系
    task_normal_instance.depends_on(task_critical_instance)
    task_background_instance.depends_on(task_normal_instance)
    
    # 创建DAG
    dag_id = huey.create_dag('test-integration')
    
    # 添加任务到DAG
    huey.add_task_to_dag(dag_id, task_critical_instance)
    huey.add_task_to_dag(dag_id, task_normal_instance)
    huey.add_task_to_dag(dag_id, task_background_instance)
    
    # 验证DAG
    is_valid = huey.validate_dag(dag_id)
    print(f"   DAG validation: {'✓ Valid' if is_valid else '✗ Invalid'}")
    
    # =========================
    # 2. 资源管理与配额设置
    # =========================
    print("2. Configuring resource management...")
    
    # 设置任务组资源配额
    huey.resource_manager.set_group_quota('critical', cpu_time=2000, memory_rss=4*1024*1024*1024)
    huey.resource_manager.set_group_quota('normal', cpu_time=1000, memory_rss=2*1024*1024*1024)
    huey.resource_manager.set_group_quota('background', cpu_time=500, memory_rss=512*1024*1024)
    
    # 检查任务是否符合配额
    for task in [task_critical_instance, task_normal_instance, task_background_instance]:
        is_allowed = huey.resource_manager.check_quota(task)
        status = "✓" if is_allowed else "✗"
        print(f"   {task.task_id}: {status} within quota")
    
    # =========================
    # 3. 动态优先级调整
    # =========================
    print("3. Adjusting task priorities...")
    
    # 记录初始优先级
    initial_priorities = {}
    for task in [task_critical_instance, task_normal_instance, task_background_instance]:
        initial_priorities[task.task_id] = task.priority
        print(f"   {task.task_id}: initial priority = {task.priority}")
    
    # 动态调整优先级
    for task in [task_critical_instance, task_normal_instance, task_background_instance]:
        new_priority = huey.adjust_task_priority(task)
        print(f"   {task.task_id}: new priority = {new_priority}")
    
    # 重新排序队列
    huey.reorder_queue()
    
    # =========================
    # 4. 机器学习预测
    # =========================
    print("4. Testing machine learning predictions...")
    
    # 准备训练数据
    historical_data = []
    for i in range(10):
        historical_data.append({
            'priority': 3,
            'sla_level': 'medium',
            'resource_quota': {'cpu_time': 200, 'memory_rss': 500*1024*1024},
            'input_size': 1000 + i * 100,
            'execution_time': 1.0 + i * 0.1,
            'success': True
        })
    
    for i in range(5):
        historical_data.append({
            'priority': 5,
            'sla_level': 'high',
            'resource_quota': {'cpu_time': 500, 'memory_rss': 1000*1024*1024},
            'input_size': 2000 + i * 200,
            'execution_time': 2.0 + i * 0.2,
            'success': True
        })
    
    # 添加训练数据
    for data in historical_data:
        huey.ml_model_manager.add_training_data(data)
    
    # 训练模型
    try:
        huey.ml_model_manager.train_models()
        print(f"   ✓ Models trained with {len(historical_data)} data entries")
    except Exception as e:
        print(f"   ✗ Model training failed: {e}")
        return
    
    # 预测任务执行时间
    for task in [task_critical_instance, task_normal_instance]:
        task.input_size = 1500
        try:
            predicted_time = huey.ml_model_manager.predict_execution_time(task)
            print(f"   {task.task_id}: predicted execution time = {predicted_time:.2f}s")
        except Exception as e:
            print(f"   {task.task_id}: prediction failed: {e}")
    
    # =========================
    # 5. 智能调度
    # =========================
    print("5. Testing smart scheduling...")
    
    try:
        optimized_tasks = huey.smart_scheduler.optimize_scheduling(dag_id)
        print(f"   ✓ Optimized execution order: {[task.task_id for task in optimized_tasks]}")
    except Exception as e:
        print(f"   ✗ Smart scheduling failed: {e}")
    
    # =========================
    # 6. 执行任务
    # =========================
    print("6. Executing tasks...")
    
    try:
        # 执行关键任务
        critical_result = huey.execute(task_critical_instance)
        print(f"   ✓ Critical task executed: {critical_result}")
        
        # 更新任务状态
        huey.update_task_status(dag_id, task_critical_instance.task_id, 'completed', result=critical_result)
        
        # 执行普通任务
        normal_result = huey.execute(task_normal_instance)
        print(f"   ✓ Normal task executed: {normal_result}")
        
        # 更新任务状态
        huey.update_task_status(dag_id, task_normal_instance.task_id, 'completed', result=normal_result)
        
        # 执行后台任务
        background_result = huey.execute(task_background_instance)
        print(f"   ✓ Background task executed: {background_result}")
        
        # 更新任务状态
        huey.update_task_status(dag_id, task_background_instance.task_id, 'completed', result=background_result)
        
    except Exception as e:
        print(f"   ✗ Task execution failed: {e}")
    
    # =========================
    # 7. 监控与报告
    # =========================
    print("7. Generating reports...")
    
    # 获取DAG状态
    dag_status = huey.get_dag_status(dag_id)
    print(f"   DAG status: {dag_status}")
    
    # 获取系统资源使用情况
    resource_usage = huey.resource_manager.get_system_resource_usage()
    print(f"   System resource usage: CPU={resource_usage['cpu']}%, Memory={resource_usage['memory']}%")
    
    # 获取任务执行数据
    if huey.ml_model_manager.data_store:
        print(f"   ML model trained on {len(huey.ml_model_manager.data_store)} data points")
    
    print("="*50)
    print("All features test completed!")
    print("="*50)

if __name__ == "__main__":
    main()