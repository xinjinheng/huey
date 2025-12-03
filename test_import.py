import sys
print("Python version:", sys.version)

try:
    import psutil
    print("psutil imported successfully")
except ImportError as e:
    print("Failed to import psutil:", e)

try:
    from huey import MemoryHuey
    print("huey imported successfully")
except ImportError as e:
    print("Failed to import huey:", e)

try:
    from huey.monitoring import ResourceMonitor
    print("ResourceMonitor imported successfully")
except ImportError as e:
    print("Failed to import ResourceMonitor:", e)
