#!/usr/bin/env python
"""Test script with logging to file"""

import os
import sys
import traceback

# Redirect output to file
sys.stdout = open('test_output.txt', 'w')
sys.stderr = open('test_error.txt', 'w')

try:
    # Enable pure Python mode
    os.environ['MSGPACK_PUREPYTHON'] = '1'
    
    print(f"Python version: {sys.version}")
    print(f"MSGPACK_PUREPYTHON: {os.environ.get('MSGPACK_PUREPYTHON')}")
    
    import msgpack
    print(f"msgpack version: {msgpack.__version__}")
    
    # Test basic pack/unpack
    print("\nTesting basic pack/unpack...")
    data = {'key': 'value', 'number': 42}
    packed = msgpack.packb(data)
    print(f"Packed data length: {len(packed)}")
    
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
    
    # Test get_progress
    print("\nTesting get_progress...")
    progress = unpacker.get_progress()
    print(f"Progress: {progress}")
    
except Exception as e:
    print(f"\n❌ Error: {type(e).__name__}: {e}")
    traceback.print_exc()
    sys.exit(1)

print("\n🎉 Test completed successfully!")

# Close files
sys.stdout.close()
sys.stderr.close()