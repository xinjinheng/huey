import traceback

# 将错误信息写入到文件中
try:
    import huey
    with open('import_success.log', 'w') as f:
        f.write('Huey imported successfully')
except Exception as e:
    with open('import_error.log', 'w') as f:
        f.write('Error importing huey: ' + str(e) + '\n')
        traceback.print_exc(file=f)
