#!/usr/bin/env python
"""
Huey 分布式任务执行监控与资源限制示例

展示如何使用 Huey 的新功能：
1. 节点资源监控
2. 任务资源限制
3. 动态调度优化
4. 监控与告警接口
"""

import time
import random
from huey import RedisHuey, crontab
from huey.monitoring import get_resource_template
from huey.monitoring_api import MonitoringDataPersistence

# 1. 初始化 Huey 实例，启用监控和动态调度
huey = RedisHuey(
    'monitoring_example',
    host='localhost',
    port=6379,
    db=0,
    
    # 启用监控
    enable_monitoring=True,
    resource_collection_interval=5,  # 每5秒采集一次资源数据
    resource_aggregation_interval=30,  # 每30秒聚合一次资源数据
    resource_thresholds={
        'cpu': 80,  # CPU使用率超过80%触发告警
        'memory': 90,  # 内存使用率超过90%触发告警
        'disk': 90,  # 磁盘使用率超过90%触发告警
        'network': 1000  # 网络IO超过1000MB/s触发告警
    },
    
    # 监控API配置
    monitoring_api_host='0.0.0.0',
    monitoring_api_port=8080,
    monitoring_api_username='admin',
    monitoring_api_password='password',
    
    # 启用动态调度
    enable_dynamic_scheduling=True,
)

# 2. 定义不同资源需求的任务

# 轻量级任务（默认模板）
@huey.task()
def lightweight_task():
    """轻量级任务，消耗少量资源"""
    time.sleep(1)
    return f"Lightweight task completed at {time.time()}"

# CPU密集型任务
@huey.task(resource_template='cpu_intensive')
def cpu_intensive_task(duration=10):
    """CPU密集型任务，消耗大量CPU资源"""
    start = time.time()
    count = 0
    while time.time() - start < duration:
        count += 1
        # 模拟CPU密集型计算
        for i in range(100000):
            pass
    return f"CPU intensive task completed, iterations: {count}"

# IO密集型任务
@huey.task(resource_template='io_intensive')
def io_intensive_task(file_size=1024*1024*100):  # 100MB
    """IO密集型任务，消耗大量磁盘IO资源"""
    import tempfile
    import os
    
    # 写入临时文件
    with tempfile.NamedTemporaryFile(delete=False) as f:
        f.write(os.urandom(file_size))
        temp_file = f.name
    
    # 读取临时文件
    with open(temp_file, 'rb') as f:
        data = f.read()
    
    # 删除临时文件
    os.unlink(temp_file)
    
    return f"IO intensive task completed, file size: {len(data)} bytes"

# 自定义资源限制的任务
@huey.task(
    cpu_limit=2,  # 最多使用2个CPU核心
    memory_limit=512*1024*1024,  # 最多使用512MB内存
    execution_time_limit=60,  # 最多执行60秒
)
def custom_resource_task():
    """自定义资源限制的任务"""
    time.sleep(5)
    return "Custom resource task completed"

# 3. 定义周期性任务
@huey.periodic_task(crontab(minute='*/1'))
def periodic_health_check():
    """每分钟执行一次健康检查"""
    return "Health check performed"

# 4. 定义告警回调函数
def on_resource_alert(alert_data):
    """资源告警回调函数"""
    print(f"\n🚨 资源告警: {alert_data}")
    # 这里可以添加邮件、Slack等告警渠道的集成

# 注册告警回调
if huey.enable_monitoring and huey.resource_monitor:
    huey.resource_monitor.add_alert_callback(on_resource_alert)

# 5. 示例任务提交函数
def submit_example_tasks():
    """提交示例任务"""
    print("📤 提交示例任务...")
    
    # 提交轻量级任务
    for i in range(5):
        lightweight_task()
    
    # 提交CPU密集型任务
    cpu_intensive_task(5)
    
    # 提交IO密集型任务
    io_intensive_task(1024*1024*50)  # 50MB
    
    # 提交自定义资源限制的任务
    custom_resource_task()
    
    print("✅ 所有示例任务已提交")

if __name__ == '__main__':
    print("🚀 Huey 监控与资源限制示例")
    print("=" * 50)
    
    # 提交示例任务
    submit_example_tasks()
    
    print("\n📊 监控API已启动:")
    print("   - 健康检查: http://localhost:8080/health")
    print("   - 资源数据: http://localhost:8080/resources")
    print("   - 节点状态: http://localhost:8080/nodes")
    print("   - 调度日志: http://localhost:8080/scheduler/logs")
    print("   - Prometheus指标: http://localhost:8080/metrics")
    
    print("\n🔍 按 Ctrl+C 停止示例")
    
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n👋 示例结束")