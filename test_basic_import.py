#!/usr/bin/env python3
"""
Basic test for msgpack import
"""
print("Testing msgpack import...")

import sys
print(f"Python version: {sys.version}")
print(f"Python path: {sys.path}")

import os
print(f"MSGPACK_PUREPYTHON: {os.environ.get('MSGPACK_PUREPYTHON')}")

# Try to import msgpack
try:
    import msgpack
    print("msgpack imported successfully!")
    print(f"msgpack version: {msgpack.__version__}")
    print(f"Unpacker class: {msgpack.Unpacker}")
    print(f"Has patch_unpacker: {hasattr(msgpack, 'patch_unpacker')}")
except Exception as e:
    print(f"Error importing msgpack: {type(e).__name__}: {e}")
    import traceback
    traceback.print_exc()

print("\nTest completed!")
