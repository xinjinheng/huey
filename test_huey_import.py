import traceback

try:
    import huey
    print('Huey imported successfully')
except Exception as e:
    print('Error importing huey:', e)
    traceback.print_exc()
