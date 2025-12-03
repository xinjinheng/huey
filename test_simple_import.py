#!/usr/bin/env python3
import sys

print("测试 Huey 核心模块导入...")
try:
    import huey
    print("✓ huey 模块导入成功")
except Exception as e:
    print(f"✗ huey 模块导入失败: {e}")
    sys.exit(1)

print("\n测试 Huey 监控模块导入...")
try:
    from huey.monitor import (
        MonitorManager,
        ResourceMonitor,
        TaskLimiter,
        SchedulerOptimizer,
        MonitorAPI,
        MonitorConfig
    )
    print("✓ 所有监控模块导入成功")
except Exception as e:
    print(f"✗ 监控模块导入失败: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

print("\n测试 MonitorConfig 配置类...")
try:
    config = MonitorConfig(
        api_enabled=True,
        api_host='localhost',
        api_port=8000,
        resource_monitor_interval=1,
        scheduler_optimizer_interval=5
    )
    print("✓ MonitorConfig 创建成功")
    print(f"  - API 地址: http://{config.api_host}:{config.api_port}")
except Exception as e:
    print(f"✗ MonitorConfig 创建失败: {e}")
    sys.exit(1)

print("\n测试 ResourceMonitor 资源监控器...")
try:
    resource_monitor = ResourceMonitor(config)
    print("✓ ResourceMonitor 创建成功")
    
    # 获取资源数据
    resource_data = resource_monitor.get_resource_data()
    print("✓ 资源数据采集成功")
    print(f"  - CPU 使用率: {resource_data['cpu_usage']:.2f}%")
    print(f"  - 内存使用率: {resource_data['memory_usage']:.2f}%")
    print(f"  - 磁盘使用率: {resource_data['disk_usage']:.2f}%")
except Exception as e:
    print(f"✗ ResourceMonitor 测试失败: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

print("\n测试 TaskLimiter 任务限制器...")
try:
    task_limiter = TaskLimiter(config)
    print("✓ TaskLimiter 创建成功")
    
    # 测试资源限制装饰器
    @task_limiter.task_resource_limit(cpu_limit=50, memory_limit=100)
    def test_func():
        return "test"
    
    print("✓ 任务限制装饰器应用成功")
    print(f"✓ 装饰器函数执行成功: {test_func()}")
except Exception as e:
    print(f"✗ TaskLimiter 测试失败: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

print("\n所有测试通过！🎉")
sys.exit(0)