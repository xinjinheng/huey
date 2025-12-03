#!/usr/bin/env python
"""
Huey 监控与资源限制功能测试
"""

import unittest
import time
import threading
from unittest.mock import Mock, patch, MagicMock
from huey import MemoryHuey
from huey.monitoring import ResourceMonitor, TaskResourceLimit, get_resource_template
from huey.scheduler import DynamicScheduler, TaskResourceManager
from huey.monitoring_api import MonitoringAPI, MonitoringDataPersistence

class TestResourceMonitor(unittest.TestCase):
    """资源监控模块测试"""
    
    def setUp(self):
        self.monitor = ResourceMonitor(
            collection_interval=1,
            aggregation_interval=5,
            thresholds={
                'cpu': 80,
                'memory': 90,
                'disk': 90,
                'network': 1000
            }
        )
    
    def test_resource_template(self):
        """测试资源模板获取"""
        # 测试IO密集型模板
        io_template = get_resource_template('io_intensive')
        self.assertIsNotNone(io_template)
        self.assertEqual(io_template['cpu_limit'], 1)
        self.assertEqual(io_template['memory_limit'], 256 * 1024 * 1024)
        
        # 测试CPU密集型模板
        cpu_template = get_resource_template('cpu_intensive')
        self.assertIsNotNone(cpu_template)
        self.assertEqual(cpu_template['cpu_limit'], 4)
        self.assertEqual(cpu_template['memory_limit'], 1024 * 1024 * 1024)
        
        # 测试轻量级模板
        light_template = get_resource_template('lightweight')
        self.assertIsNotNone(light_template)
        self.assertEqual(light_template['cpu_limit'], 1)
        self.assertEqual(light_template['memory_limit'], 64 * 1024 * 1024)
        
        # 测试不存在的模板
        none_template = get_resource_template('nonexistent')
        self.assertIsNone(none_template)
    
    def test_health_status(self):
        """测试健康状态评估"""
        # 正常状态
        status = self.monitor._get_health_status(40, 50, 60)
        self.assertEqual(status, 'normal')
        
        # 过载状态
        status = self.monitor._get_health_status(90, 95, 85)
        self.assertEqual(status, 'overloaded')
        
        # 空闲状态
        status = self.monitor._get_health_status(10, 20, 30)
        self.assertEqual(status, 'idle')
    
    @patch('psutil.cpu_percent')
    @patch('psutil.virtual_memory')
    @patch('psutil.disk_usage')
    @patch('psutil.net_io_counters')
    @patch('psutil.disk_io_counters')
    def test_collect_resources(self, mock_disk_io, mock_net_io, mock_disk_usage, mock_virtual_memory, mock_cpu_percent):
        """测试资源采集"""
        # 设置模拟返回值
        mock_cpu_percent.return_value = 45.2
        mock_virtual_memory.return_value.percent = 67.8
        mock_disk_usage.return_value.percent = 34.5
        mock_net_io.return_value = Mock(bytes_sent=1024000, bytes_recv=2048000)
        mock_disk_io.return_value = Mock(read_bytes=512000, write_bytes=1024000)
        
        # 采集资源
        resources = self.monitor._collect_resources()
        
        # 验证采集结果
        self.assertEqual(resources['cpu_usage'], 45.2)
        self.assertEqual(resources['memory_usage'], 67.8)
        self.assertEqual(resources['disk_usage'], 34.5)
        self.assertEqual(resources['network_io']['bytes_sent'], 1024000)
        self.assertEqual(resources['disk_io']['read_bytes'], 512000)

class TestTaskResourceLimit(unittest.TestCase):
    """任务资源限制模块测试"""
    
    def setUp(self):
        self.resource_limit = TaskResourceLimit(
            cpu_limit=2,
            memory_limit=512 * 1024 * 1024,
            io_limit=100 * 1024 * 1024,
            execution_time_limit=60
        )
    
    def test_check_cpu_limit(self):
        """测试CPU限制检查"""
        # 未超过限制
        result = self.resource_limit.check_cpu_limit(1)
        self.assertTrue(result)
        
        # 超过限制
        result = self.resource_limit.check_cpu_limit(3)
        self.assertFalse(result)
    
    def test_check_memory_limit(self):
        """测试内存限制检查"""
        # 未超过限制
        result = self.resource_limit.check_memory_limit(256 * 1024 * 1024)
        self.assertTrue(result)
        
        # 超过限制
        result = self.resource_limit.check_memory_limit(1024 * 1024 * 1024)
        self.assertFalse(result)
    
    def test_check_execution_time(self):
        """测试执行时间限制检查"""
        start_time = time.time() - 30  # 已执行30秒
        
        # 未超过限制
        result = self.resource_limit.check_execution_time(start_time)
        self.assertTrue(result)
        
        # 超过限制
        start_time = time.time() - 70  # 已执行70秒
        result = self.resource_limit.check_execution_time(start_time)
        self.assertFalse(result)

class TestDynamicScheduler(unittest.TestCase):
    """动态调度模块测试"""
    
    def setUp(self):
        self.resource_monitor = Mock()
        self.resource_manager = TaskResourceManager()
        self.scheduler = DynamicScheduler(
            resource_monitor=self.resource_monitor,
            task_resource_manager=self.resource_manager
        )
    
    def test_register_node(self):
        """测试节点注册"""
        node_id = 'node-123'
        self.scheduler.register_node(node_id, '192.168.1.100')
        
        # 验证节点已注册
        self.assertIn(node_id, self.scheduler._nodes)
        self.assertEqual(self.scheduler._nodes[node_id].node_id, node_id)
        self.assertEqual(self.scheduler._nodes[node_id].ip_address, '192.168.1.100')
    
    def test_unregister_node(self):
        """测试节点注销"""
        node_id = 'node-123'
        self.scheduler.register_node(node_id, '192.168.1.100')
        self.scheduler.unregister_node(node_id)
        
        # 验证节点已注销
        self.assertNotIn(node_id, self.scheduler._nodes)
    
    def test_calculate_load_score(self):
        """测试负载评分计算"""
        # 模拟节点信息
        node_info = Mock()
        node_info.cpu_usage = 45.2
        node_info.memory_usage = 67.8
        node_info.disk_usage = 34.5
        node_info.active_tasks = 5
        
        score = self.scheduler._calculate_load_score(node_info)
        
        # 验证评分在合理范围内
        self.assertGreater(score, 0)
        self.assertLess(score, 100)

class TestMonitoringAPI(unittest.TestCase):
    """监控API模块测试"""
    
    def setUp(self):
        self.resource_monitor = Mock()
        self.scheduler = Mock()
        self.api = MonitoringAPI(
            resource_monitor=self.resource_monitor,
            scheduler=self.scheduler,
            host='0.0.0.0',
            port=8080
        )
    
    def test_health_endpoint(self):
        """测试健康检查端点"""
        # 模拟资源监控返回
        self.resource_monitor.get_current_resources.return_value = {
            'cpu_usage': 45.2,
            'memory_usage': 67.8,
            'disk_usage': 34.5
        }
        self.resource_monitor.get_health_status.return_value = 'healthy'
        
        # 创建模拟请求
        class MockRequest:
            pass
        
        request = MockRequest()
        
        # 调用健康检查端点
        response = self.api._health(request)
        
        # 验证响应
        self.assertEqual(response.status_code, 200)
        self.assertIn('status', response.json)
        self.assertEqual(response.json['status'], 'healthy')
    
    def test_resources_endpoint(self):
        """测试资源数据端点"""
        # 模拟资源监控返回
        mock_resources = {
            'timestamp': '2024-01-01T00:00:00Z',
            'cpu_usage': 45.2,
            'memory_usage': 67.8,
            'disk_usage': 34.5
        }
        self.resource_monitor.get_current_resources.return_value = mock_resources
        
        # 创建模拟请求
        class MockRequest:
            pass
        
        request = MockRequest()
        
        # 调用资源数据端点
        response = self.api._resources(request)
        
        # 验证响应
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json, mock_resources)

class TestHueyIntegration(unittest.TestCase):
    """Huey集成测试"""
    
    def setUp(self):
        self.huey = MemoryHuey(
            'test_monitoring',
            enable_monitoring=True,
            enable_dynamic_scheduling=True
        )
    
    def test_huey_initialization_with_monitoring(self):
        """测试Huey实例初始化时是否正确设置监控和调度"""
        # 验证监控组件已初始化
        self.assertTrue(self.huey.enable_monitoring)
        self.assertIsNotNone(self.huey.resource_monitor)
        self.assertIsNotNone(self.huey.monitoring_api)
        
        # 验证调度组件已初始化
        self.assertTrue(self.huey.enable_dynamic_scheduling)
        self.assertIsNotNone(self.huey.dynamic_scheduler)
    
    def test_task_with_resource_template(self):
        """测试使用资源模板的任务"""
        @self.huey.task(resource_template='cpu_intensive')
        def cpu_task():
            return 'done'
        
        # 验证任务资源限制已正确设置
        self.assertEqual(cpu_task.cpu_limit, 4)
        self.assertEqual(cpu_task.memory_limit, 1024 * 1024 * 1024)
    
    def test_task_with_custom_resources(self):
        """测试使用自定义资源限制的任务"""
        @self.huey.task(
            cpu_limit=2,
            memory_limit=512 * 1024 * 1024,
            execution_time_limit=60
        )
        def custom_task():
            return 'done'
        
        # 验证任务资源限制已正确设置
        self.assertEqual(custom_task.cpu_limit, 2)
        self.assertEqual(custom_task.memory_limit, 512 * 1024 * 1024)
        self.assertEqual(custom_task.execution_time_limit, 60)

if __name__ == '__main__':
    unittest.main()