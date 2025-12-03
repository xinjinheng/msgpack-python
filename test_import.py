import sys
print('Python path:', sys.path)
import os
print('MSGPACK_PUREPYTHON:', os.environ.get('MSGPACK_PUREPYTHON'))
try:
    import msgpack
    print('Import successful')
except Exception as e:
    print('Import failed:', type(e).__name__, str(e))
    import traceback
    traceback.print_exc()