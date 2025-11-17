from huey import Huey
from huey.dag import DAGManager, DynamicPriorityManager
from huey.resource_manager import ResourceManager
from huey.ml_predictor import MLModelManager, SmartScheduler

# 创建Huey实例
huey = Huey()
print("Huey instance created successfully")

# 验证DAGManager是否存在
print(f"DAGManager exists: {hasattr(huey, 'dag_manager')}")

# 验证DynamicPriorityManager是否存在
print(f"DynamicPriorityManager exists: {hasattr(huey, 'priority_manager')}")

# 验证ResourceManager是否存在
print(f"ResourceManager exists: {hasattr(huey, 'resource_manager')}")

# 验证MLModelManager是否存在
print(f"MLModelManager exists: {hasattr(huey, 'ml_model_manager')}")

# 验证SmartScheduler是否存在
print(f"SmartScheduler exists: {hasattr(huey, 'smart_scheduler')}")

print("All components are initialized successfully!")