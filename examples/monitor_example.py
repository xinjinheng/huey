#!/usr/bin/env python
"""Huey 监控与资源限制示例"""

from huey import RedisHuey
import time
import random

# 创建带有监控功能的 Huey 实例
huey = RedisHuey(
    'monitor-example',
    monitor_enabled=True,  # 启用监控
    monitor_collect_interval=5,  # 资源采集间隔（秒）
    monitor_aggregate_interval=30,  # 数据聚合间隔（秒）
    monitor_cpu_threshold=80,  # CPU 使用率阈值（百分比）
    monitor_memory_threshold=90,  # 内存使用率阈值（百分比）
    monitor_max_concurrency=5,  # 节点最大任务并发数
    monitor_api_enabled=True,  # 启用 API 服务器
    monitor_api_port=8080  # API 服务器端口
)

# 使用资源限制装饰器定义任务
@huey.task(
    cpu_limit=1,  # CPU 核心数限制
    memory_limit=256,  # 内存限制（MB）
    execution_time_limit=60,  # 执行时间限制（秒）
    retries=2,
    retry_delay=10
)
def cpu_intensive_task(task_id):
    """CPU 密集型任务示例"""
    print(f"开始执行 CPU 密集型任务: {task_id}")
    
    # 模拟 CPU 密集型操作
    result = 0
    for i in range(10**7):
        result += i
    
    time.sleep(random.randint(1, 10))
    print(f"完成执行 CPU 密集型任务: {task_id}")
    return result

@huey.task(
    resource_type='io_intensive',  # 使用预定义的资源模板
    retries=2,
    retry_delay=5
)
def io_intensive_task(task_id):
    """IO 密集型任务示例"""
    print(f"开始执行 IO 密集型任务: {task_id}")
    
    # 模拟 IO 密集型操作
    time.sleep(random.randint(5, 15))
    
    print(f"完成执行 IO 密集型任务: {task_id}")
    return f"Task {task_id} completed successfully"

@huey.task(
    resource_type='lightweight',  # 使用预定义的资源模板
    execution_time_limit=30
)
def lightweight_task(task_id):
    """轻量级任务示例"""
    print(f"开始执行轻量级任务: {task_id}")
    
    # 模拟轻量级操作
    time.sleep(random.randint(1, 5))
    
    print(f"完成执行轻量级任务: {task_id}")
    return f"Lightweight task {task_id} done"

@huey.periodic_task(
    crontab(minute='*/5'),  # 每 5 分钟执行一次
    resource_type='lightweight'
)
def periodic_monitoring_task():
    """周期性监控任务示例"""
    print("执行周期性监控任务")
    
    # 获取资源使用情况
    if huey.monitor:
        resource_data = huey.monitor.get_resource_data()
        task_stats = huey.monitor.get_task_stats()
        
        print(f"资源使用情况: {resource_data}")
        print(f"任务统计信息: {task_stats}")
    
    return "Periodic monitoring completed"

if __name__ == '__main__':
    print("Huey 监控与资源限制示例")
    print(f"监控 API 地址: http://localhost:{huey.monitor.config.api_port}" if huey.monitor else "监控未启用")
    
    # 提交一些测试任务
    print("提交测试任务...")
    
    # 提交 CPU 密集型任务
    for i in range(3):
        cpu_intensive_task(i)
    
    # 提交 IO 密集型任务
    for i in range(5):
        io_intensive_task(i)
    
    # 提交轻量级任务
    for i in range(10):
        lightweight_task(i)
    
    print("所有测试任务已提交")
    print("请启动 Huey 消费者来执行这些任务:")
    print("huey_consumer.py monitor_example.huey")
