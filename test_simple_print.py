print("Hello from Python!")
import sys
print(f"Python version: {sys.version}")

import os
os.environ['MSGPACK_PUREPYTHON'] = '1'
print(f"MSGPACK_PUREPYTHON set to: {os.environ['MSGPACK_PUREPYTHON']}")

try:
    import msgpack
    print(f"Successfully imported msgpack version: {msgpack.__version__}")
except Exception as e:
    print(f"Failed to import msgpack: {type(e).__name__}: {e}")
    import traceback
    traceback.print_exc()