#!/usr/bin/env python
import os
import sys
import tempfile
import traceback

# Add current directory to path
sys.path.insert(0, os.getcwd())

print("Starting simple test...")
print(f"Python version: {sys.version}")

try:
    import msgpack
    print(f"msgpack imported successfully, version: {msgpack.__version__}")
    
    # Test basic pack/unpack
    data = {"key": "value"}
    packed = msgpack.packb(data)
    unpacked = msgpack.unpackb(packed)
    print(f"Basic pack/unpack works: {data} -> {unpacked}")
    
    # Test Unpacker
    unpacker = msgpack.Unpacker()
    unpacker.feed(packed)
    result = next(unpacker)
    print(f"Unpacker works: {result}")
    
    # Test checkpoint methods exist
    print(f"Unpacker has get_progress: {hasattr(unpacker, 'get_progress')}")
    print(f"Unpacker has save_checkpoint: {hasattr(unpacker, 'save_checkpoint')}")
    print(f"Unpacker has load_checkpoint: {hasattr(unpacker, 'load_checkpoint')}")
    
    print("All basic tests passed!")
    
except Exception as e:
    print(f"Error: {type(e).__name__}: {e}")
    traceback.print_exc()
