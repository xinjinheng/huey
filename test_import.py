try:
    from huey.contrib.resource_monitor import ResourceMonitor, TaskResourceLimiter
    print('Resource monitor imported successfully')
except Exception as e:
    print('Error importing resource monitor:', e)
    import traceback
    traceback.print_exc()