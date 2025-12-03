#!/usr/bin/env python3
import sys
import time
import threading
import json
from huey import Huey
from huey.monitor import MonitorManager, MonitorConfig

# 测试 Huey 监控系统的基本功能
def test_monitor_basic():
    print("=== 测试 Huey 监控系统基本功能 ===")
    
    try:
        # 创建 Huey 实例并启用监控
        huey = Huey(
            'test-monitor',
            monitor_enabled=True,
            monitor_config={
                'api_enabled': True,
                'api_host': 'localhost',
                'api_port': 8000,
                'resource_monitor_interval': 1,
                'scheduler_optimizer_interval': 5,
                'alert_thresholds': {
                    'cpu_usage': 80,
                    'memory_usage': 85,
                    'disk_usage': 90
                }
            }
        )
        
        print("✓ Huey 实例创建成功，监控系统已启用")
        
        # 检查监控管理器是否存在
        if huey.monitor:
            print("✓ 监控管理器存在")
            
            # 检查各个监控组件是否存在
            if huey.monitor.resource_monitor:
                print("✓ 资源监控器存在")
            
            if huey.monitor.task_limiter:
                print("✓ 任务限制器存在")
            
            if huey.monitor.scheduler_optimizer:
                print("✓ 调度优化器存在")
            
            if huey.monitor.monitor_api:
                print("✓ 监控 API 存在")
                print(f"  - API URL: {huey.monitor.monitor_api.get_api_url()}")
        
        # 定义一个简单的任务
        @huey.task(cpu_limit=50, memory_limit=100, execution_time_limit=30)
        def test_task(x, y):
            print(f"执行任务: {x} + {y} = {x + y}")
            time.sleep(1)
            return x + y
        
        print("✓ 带资源限制的任务定义成功")
        
        # 检查任务是否有资源配置
        if hasattr(test_task, 'resource_config'):
            print("✓ 任务包含资源配置")
            print(f"  - CPU 限制: {test_task.resource_config['cpu_limit']}%")
            print(f"  - 内存限制: {test_task.resource_config['memory_limit']}MB")
            print(f"  - 执行时间限制: {test_task.resource_config['execution_time_limit']}秒")
        
        # 运行任务
        result = test_task(10, 20)
        print(f"✓ 任务已提交，任务 ID: {result.id}")
        
        # 等待任务完成
        time.sleep(2)
        
        # 检查任务结果
        if result.get(blocking=False):
            print(f"✓ 任务执行成功，结果: {result.get()}")
        
        # 获取资源数据
        if huey.monitor:
            resource_data = huey.monitor.get_resource_data()
            print("✓ 获取资源数据成功")
            print(f"  - CPU 使用率: {resource_data['cpu_usage']:.2f}%")
            print(f"  - 内存使用率: {resource_data['memory_usage']:.2f}%")
            print(f"  - 磁盘使用率: {resource_data['disk_usage']:.2f}%")
        
        # 停止 Huey
        huey.shutdown()
        print("✓ Huey 已关闭")
        
        return True
        
    except Exception as e:
        print(f"✗ 测试失败: {e}")
        import traceback
        traceback.print_exc()
        return False

# 测试不带监控的情况
def test_without_monitor():
    print("\n=== 测试不带监控的 Huey ===")
    
    try:
        # 创建不带监控的 Huey 实例
        huey = Huey('test-without-monitor', monitor_enabled=False)
        
        print("✓ Huey 实例创建成功，监控系统已禁用")
        
        # 检查监控管理器是否不存在
        if not huey.monitor:
            print("✓ 监控管理器不存在")
        
        # 定义一个简单的任务
        @huey.task()
        def simple_task(x, y):
            print(f"执行简单任务: {x} * {y} = {x * y}")
            return x * y
        
        print("✓ 简单任务定义成功")
        
        # 运行任务
        result = simple_task(5, 6)
        print(f"✓ 任务已提交，任务 ID: {result.id}")
        
        # 等待任务完成
        time.sleep(1)
        
        # 检查任务结果
        if result.get(blocking=False):
            print(f"✓ 任务执行成功，结果: {result.get()}")
        
        # 停止 Huey
        huey.shutdown()
        print("✓ Huey 已关闭")
        
        return True
        
    except Exception as e:
        print(f"✗ 测试失败: {e}")
        import traceback
        traceback.print_exc()
        return False

if __name__ == '__main__':
    print("开始测试 Huey 监控系统...")
    
    # 运行测试
    test1 = test_monitor_basic()
    test2 = test_without_monitor()
    
    # 输出测试结果
    print("\n=== 测试结果 ===")
    print(f"带监控的 Huey: {'通过' if test1 else '失败'}")
    print(f"不带监控的 Huey: {'通过' if test2 else '失败'}")
    
    if test1 and test2:
        print("\n所有测试通过！🎉")
        sys.exit(0)
    else:
        print("\n部分测试失败！💥")
        sys.exit(1)