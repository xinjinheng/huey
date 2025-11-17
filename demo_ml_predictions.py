#!/usr/bin/env python3
"""
演示机器学习预测功能
"""

from huey import MemoryHuey
import time
import datetime

# 创建Huey实例，使用内存存储
huey = MemoryHuey('test-ml', immediate=True)

# 定义DAG任务
@huey.dag_task(priority=3, sla_level='high', resource_quota={'cpu_time': 300, 'memory_rss': 500*1024*1024})
def task_compute(x, y):
    """计算密集型任务"""
    print(f"Compute task executing: {x} + {y} = {x+y}")
    time.sleep(1.5)  # 模拟较长执行时间
    return x + y

@huey.dag_task(priority=2, sla_level='medium', resource_quota={'cpu_time': 200, 'memory_rss': 300*1024*1024})
def task_io(data):
    """I/O密集型任务"""
    print(f"I/O task executing: processing {data}")
    time.sleep(0.8)  # 模拟较短执行时间
    return f"Processed: {data}"

def main():
    print("="*50)
    print("Huey Machine Learning Predictions Demo")
    print("="*50)
    
    # 1. 准备训练数据
    print("Preparing training data...")
    
    # 模拟一些历史任务数据
    historical_data = [
        {
            'priority': 3,
            'sla_level': 'high',
            'resource_quota': {'cpu_time': 300, 'memory_rss': 500*1024*1024},
            'input_size': 1000,
            'execution_time': 2.5,
            'success': True
        },
        {
            'priority': 2,
            'sla_level': 'medium',
            'resource_quota': {'cpu_time': 200, 'memory_rss': 300*1024*1024},
            'input_size': 500,
            'execution_time': 1.2,
            'success': True
        },
        {
            'priority': 1,
            'sla_level': 'low',
            'resource_quota': {'cpu_time': 100, 'memory_rss': 100*1024*1024},
            'input_size': 100,
            'execution_time': 0.3,
            'success': True
        },
        {
            'priority': 3,
            'sla_level': 'high',
            'resource_quota': {'cpu_time': 500, 'memory_rss': 1000*1024*1024},
            'input_size': 2000,
            'execution_time': 5.1,
            'success': True
        },
        {
            'priority': 2,
            'sla_level': 'medium',
            'resource_quota': {'cpu_time': 300, 'memory_rss': 500*1024*1024},
            'input_size': 800,
            'execution_time': 2.0,
            'success': True
        }
    ]
    
    # 将历史数据添加到ML模型管理器
    for data in historical_data:
        huey.ml_model_manager.add_training_data(data)
    
    print(f"Added {len(historical_data)} training data entries")
    
    # 2. 训练模型
    print("Training models...")
    
    try:
        huey.ml_model_manager.train_models()
        print("Models trained successfully")
    except Exception as e:
        print(f"Model training failed: {e}")
        return
    
    # 3. 创建新任务并预测
    print("Creating new tasks...")
    
    compute_task = task_compute(10, 20)
    io_task = task_io("large_data_file.txt")
    
    # 为任务添加更多特征
    compute_task.input_size = 1500  # 添加输入大小特征
    io_task.input_size = 2500  # 添加输入大小特征
    
    # 4. 预测执行时间
    print("Predicting execution times...")
    
    try:
        compute_time = huey.ml_model_manager.predict_execution_time(compute_task)
        print(f"Compute task execution time prediction: {compute_time:.2f}s")
    except Exception as e:
        print(f"Compute task prediction failed: {e}")
    
    try:
        io_time = huey.ml_model_manager.predict_execution_time(io_task)
        print(f"I/O task execution time prediction: {io_time:.2f}s")
    except Exception as e:
        print(f"I/O task prediction failed: {e}")
    
    # 5. 预测失败风险
    print("Predicting failure risks...")
    
    try:
        compute_failure = huey.ml_model_manager.predict_failure_risk(compute_task)
        print(f"Compute task failure risk prediction: {compute_failure:.2f}%")
    except Exception as e:
        print(f"Compute task failure prediction failed: {e}")
    
    try:
        io_failure = huey.ml_model_manager.predict_failure_risk(io_task)
        print(f"I/O task failure risk prediction: {io_failure:.2f}%")
    except Exception as e:
        print(f"I/O task failure prediction failed: {e}")
    
    # 6. 智能调度建议
    print("Generating smart scheduling suggestions...")
    
    # 创建DAG并添加任务
    dag_id = huey.create_dag('test-ml-dag')
    huey.add_task_to_dag(dag_id, compute_task)
    huey.add_task_to_dag(dag_id, io_task)
    
    try:
        optimized_order = huey.smart_scheduler.optimize_scheduling(dag_id)
        print(f"Optimized task execution order: {[task.task_id for task in optimized_order]}")
    except Exception as e:
        print(f"Smart scheduling failed: {e}")
    
    # 7. 模拟任务执行并收集数据
    print("Simulating task execution...")
    
    try:
        result = huey.execute(compute_task)
        print(f"Compute task executed successfully: {result}")
    except Exception as e:
        print(f"Compute task execution failed: {e}")
    
    try:
        result = huey.execute(io_task)
        print(f"I/O task executed successfully: {result}")
    except Exception as e:
        print(f"I/O task execution failed: {e}")
    
    print("="*50)
    print("ML Predictions Demo completed!")
    print("="*50)

if __name__ == "__main__":
    main()