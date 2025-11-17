import json
import os
import time
import threading
from collections import defaultdict
from sklearn.linear_model import LinearRegression
from sklearn.tree import DecisionTreeClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import mean_squared_error, accuracy_score
import numpy as np

class MLModelManager(object):
    """机器学习模型管理器，负责模型训练和预测"""
    def __init__(self, huey):
        self.huey = huey
        self.data_store = []
        self.model_path = os.path.join(os.getcwd(), 'ml_models')
        self.execution_time_model = None
        self.failure_risk_model = None
        self.is_training = False
        self._lock = threading.Lock()
        
        # 确保模型目录存在
        if not os.path.exists(self.model_path):
            os.makedirs(self.model_path)
        
        # 加载预训练模型（如果存在）
        self._load_models()
    
    def _load_models(self):
        """加载预训练模型"""
        # 注意：这里为了简单起见，我们没有实现模型的持久化加载
        # 在实际应用中，应该将训练好的模型保存到文件并加载
        pass
    
    def _save_models(self):
        """保存训练好的模型"""
        # 注意：这里为了简单起见，我们没有实现模型的持久化保存
        pass
    
    def log_task_execution(self, task):
        """记录任务执行数据"""
        if not task.execution_time:
            return
        
        # 提取特征
        features = {
            'task_type': task.task_type or 'unknown',
            'input_size': task.input_size or 0,
            'priority': task.priority,
            'sla_level': task.sla_level,
            'dep_count': len(task.dependencies),
            'execution_time': task.execution_time,
            'success': 1 if task.status == 'completed' else 0,
            'timestamp': time.time()
        }
        
        with self._lock:
            self.data_store.append(features)
            
        # 当数据量足够时自动训练模型
        if len(self.data_store) > 100 and not self.is_training:
            threading.Thread(target=self._train_models, daemon=True).start()
    
    def _train_models(self):
        """训练机器学习模型"""
        with self._lock:
            if self.is_training or len(self.data_store) < 50:
                return
            self.is_training = True
            
            # 创建副本以避免并发问题
            data_copy = self.data_store.copy()
        
        try:
            # 训练执行时间预测模型
            if len(data_copy) >= 50:
                self._train_execution_time_model(data_copy)
            
            # 训练失败风险预测模型
            if len(data_copy) >= 50:
                self._train_failure_risk_model(data_copy)
            
            # 保存模型
            self._save_models()
        finally:
            with self._lock:
                self.is_training = False
    
    def _train_execution_time_model(self, data):
        """训练执行时间预测模型"""
        # 提取特征和标签
        X = []
        y = []
        
        for item in data:
            # 简单的特征工程
            feature_vec = [
                item['input_size'],
                item['priority'],
                len(item['dependencies']),
                1 if item['sla_level'] == 'high' else 0,
                1 if item['sla_level'] == 'medium' else 0,
                1 if item['sla_level'] == 'low' else 0
            ]
            
            X.append(feature_vec)
            y.append(item['execution_time'])
        
        if len(X) < 2:
            return
        
        X = np.array(X)
        y = np.array(y)
        
        # 划分训练集和测试集
        X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
        
        # 训练线性回归模型
        model = LinearRegression()
        model.fit(X_train, y_train)
        
        # 评估模型
        y_pred = model.predict(X_test)
        mse = mean_squared_error(y_test, y_pred)
        print(f"Execution time model MSE: {mse:.4f}")
        
        self.execution_time_model = model
    
    def _train_failure_risk_model(self, data):
        """训练失败风险预测模型"""
        # 提取特征和标签
        X = []
        y = []
        
        for item in data:
            # 简单的特征工程
            feature_vec = [
                item['input_size'],
                item['priority'],
                len(item['dependencies']),
                1 if item['sla_level'] == 'high' else 0,
                1 if item['sla_level'] == 'medium' else 0,
                1 if item['sla_level'] == 'low' else 0
            ]
            
            X.append(feature_vec)
            y.append(0 if item['success'] else 1)  # 0=成功, 1=失败
        
        if len(X) < 2:
            return
        
        X = np.array(X)
        y = np.array(y)
        
        # 划分训练集和测试集
        X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
        
        # 训练决策树分类器
        model = DecisionTreeClassifier(random_state=42)
        model.fit(X_train, y_train)
        
        # 评估模型
        y_pred = model.predict(X_test)
        accuracy = accuracy_score(y_test, y_pred)
        print(f"Failure risk model accuracy: {accuracy:.4f}")
        
        self.failure_risk_model = model
    
    def predict_execution_time(self, task):
        """预测任务执行时间"""
        if not self.execution_time_model:
            return None
        
        # 提取特征
        feature_vec = [
            task.input_size or 0,
            task.priority,
            len(task.dependencies),
            1 if task.sla_level == 'high' else 0,
            1 if task.sla_level == 'medium' else 0,
            1 if task.sla_level == 'low' else 0
        ]
        
        X = np.array([feature_vec])
        prediction = self.execution_time_model.predict(X)[0]
        return max(prediction, 0.1)  # 确保预测时间为正数
    
    def predict_failure_risk(self, task):
        """预测任务失败风险"""
        if not self.failure_risk_model:
            return 0.1  # 默认风险
        
        # 提取特征
        feature_vec = [
            task.input_size or 0,
            task.priority,
            len(task.dependencies),
            1 if task.sla_level == 'high' else 0,
            1 if task.sla_level == 'medium' else 0,
            1 if task.sla_level == 'low' else 0
        ]
        
        X = np.array([feature_vec])
        prediction = self.failure_risk_model.predict_proba(X)[0][1]  # 失败概率
        return prediction
    
    def get_model_info(self):
        """获取模型信息"""
        return {
            'execution_time_model_available': self.execution_time_model is not None,
            'failure_risk_model_available': self.failure_risk_model is not None,
            'training_data_count': len(self.data_store),
            'is_training': self.is_training
        }

class SmartScheduler(object):
    """智能调度器，根据机器学习预测结果优化任务调度"""
    def __init__(self, huey):
        self.huey = huey
    
    def schedule_task(self, task, delay=None):
        """根据预测结果调度任务"""
        if delay is None and task.predicted_execution_time:
            # 基于预测执行时间进行延迟调度
            delay = task.predicted_execution_time * 0.1  # 预留10%的缓冲时间
        
        # 根据预测的失败风险调整重试次数
        if task.predicted_failure_rate:
            if task.predicted_failure_rate > 0.5:
                task.retries = max(task.retries, 3)
            elif task.predicted_failure_rate > 0.2:
                task.retries = max(task.retries, 2)
        
        # 将任务放入队列
        return self.huey.enqueue(task, delay=delay)
    
    def assign_worker(self, task):
        """为任务分配合适的worker"""
        # 这里实现简化的worker分配逻辑
        # 在实际应用中，应该考虑worker的历史故障率、当前负载等因素
        workers = self.huey.storage.get_workers()  # 假设存储后端支持获取worker列表
        
        if not workers:
            return None
        
        # 简单策略：优先选择历史故障率低的worker
        # 这里我们假设worker有一个'failure_rate'属性
        workers.sort(key=lambda w: getattr(w, 'failure_rate', 0))
        return workers[0]
    
    def optimize_queue(self):
        """优化任务队列，根据预测结果重新排序"""
        # 这里实现简化的队列优化逻辑
        # 优先处理：
        # 1. 高优先级任务
        # 2. 失败风险低的任务
        # 3. 执行时间短的任务
        tasks = self.huey.storage.get_pending_tasks()  # 假设存储后端支持获取待处理任务
        
        if not tasks:
            return
        
        def task_priority(task):
            # 计算任务优先级分数
            priority_score = task.priority * 10  # 优先级权重
            failure_risk = task.predicted_failure_rate or 0.5
            exec_time = task.predicted_execution_time or 60  # 默认60秒
            
            # 失败风险越高，分数越低（越不优先）
            # 执行时间越长，分数越低（越不优先）
            return priority_score - (failure_risk * 5) - (exec_time / 10)
        
        # 重新排序任务
        tasks.sort(key=task_priority, reverse=True)
        
        # 将重新排序后的任务放回队列
        # 注意：这里需要与存储后端交互，实际实现取决于存储后端
        for task in tasks:
            self.huey.storage.requeue_task(task)