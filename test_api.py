from huey.api import Huey

# 尝试创建一个简单的Huey实例
huey = Huey('test')
print('Huey instance created:', huey)

# 检查基本属性
print('Name:', huey.name)
print('Storage:', huey.storage)
