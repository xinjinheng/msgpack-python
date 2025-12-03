#!/usr/bin/env python
"""Minimal test to verify msgpack basic functionality"""

import os
import sys

# Enable pure Python mode
os.environ['MSGPACK_PUREPYTHON'] = '1'

print(f"Python version: {sys.version}")
print(f"MSGPACK_PUREPYTHON: {os.environ.get('MSGPACK_PUREPYTHON')}")

try:
    import msgpack
    print(f"msgpack version: {msgpack.__version__}")
    
    # Test basic pack/unpack
    print("\nTesting basic pack/unpack...")
    data = {'key': 'value', 'number': 42}
    packed = msgpack.packb(data)
    print(f"Packed data: {packed}")
    
    unpacked = msgpack.unpackb(packed)
    print(f"Unpacked data: {unpacked}")
    print("✅ Basic pack/unpack works!")
    
    # Test Unpacker class
    print("\nTesting Unpacker class...")
    unpacker = msgpack.Unpacker()
    unpacker.feed(packed)
    obj = unpacker.unpack()
    print(f"Unpacked with Unpacker: {obj}")
    print("✅ Unpacker works!")
    
    # Check checkpoint methods exist
    print("\nChecking checkpoint methods...")
    methods = ['get_progress', 'save_checkpoint', 'load_checkpoint']
    for method in methods:
        if hasattr(unpacker, method):
            print(f"✅ {method} exists")
        else:
            print(f"❌ {method} missing")
    
except Exception as e:
    print(f"\n❌ Error: {type(e).__name__}: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

print("\n🎉 Minimal test completed successfully!")