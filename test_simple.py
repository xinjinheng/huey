from huey import Huey

huey = Huey('test')
print('Huey instance created successfully')
print(f'Has DAG manager: {hasattr(huey, "dag_manager")}')
print(f'Has priority manager: {hasattr(huey, "priority_manager")}')
print(f'Has resource manager: {hasattr(huey, "resource_manager")}')
print(f'Has ML model manager: {hasattr(huey, "ml_model_manager")}')
print(f'Has smart scheduler: {hasattr(huey, "smart_scheduler")}')