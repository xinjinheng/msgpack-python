#!/usr/bin/env python
"""Complete test for msgpack checkpoint functionality"""

import os
import sys

# Enable pure Python mode for consistent testing BEFORE importing msgpack
os.environ['MSGPACK_PUREPYTHON'] = '1'

import msgpack
import tempfile
from msgpack.exceptions import CheckpointError

# Create test data
def create_test_data(num_objects=1000):
    """Create test msgpack data"""
    data = []
    for i in range(num_objects):
        data.append({
            'id': i,
            'name': f'object_{i}',
            'value': i * 2,
            'is_active': i % 2 == 0
        })
    return msgpack.packb(data)

def test_checkpoint_functionality():
    """Test complete checkpoint functionality"""
    print("Testing msgpack checkpoint functionality...")
    
    # Create test data
    test_data = create_test_data(100)
    
    # Create temporary checkpoint file
    with tempfile.NamedTemporaryFile(delete=False) as f:
        checkpoint_file = f.name
    
    try:
        # First pass: unpack first 30 objects and save checkpoint
        print("\n--- First pass: unpack first 30 objects ---")
        unpacker = msgpack.Unpacker(use_list=True, raw=False)
        unpacker.feed(test_data)
        
        objects = []
        for i in range(30):
            obj = unpacker.unpack()
            objects.append(obj)
            print(f"Unpacked object {i+1}/{len(objects)}: {obj['id']}")
        
        print(f"\nProgress after first pass: {unpacker.get_progress()}")
        
        # Save checkpoint
        print(f"Saving checkpoint to {checkpoint_file}")
        unpacker.save_checkpoint(checkpoint_file)
        
        # Second pass: load checkpoint and unpack remaining objects
        print("\n--- Second pass: load checkpoint and unpack remaining ---")
        unpacker2 = msgpack.Unpacker()
        unpacker2.load_checkpoint(checkpoint_file)
        
        print(f"Progress after loading checkpoint: {unpacker2.get_progress()}")
        
        remaining_objects = []
        while True:
            try:
                obj = unpacker2.unpack()
                remaining_objects.append(obj)
                print(f"Unpacked object {len(objects) + len(remaining_objects)}: {obj['id']}")
            except StopIteration:
                break
        
        # Verify total objects
        total_objects = objects + remaining_objects
        print(f"\nTotal unpacked objects: {len(total_objects)}")
        assert len(total_objects) == 100, f"Expected 100 objects, got {len(total_objects)}"
        
        # Verify data integrity
        for i, obj in enumerate(total_objects):
            assert obj['id'] == i, f"Object {i} has incorrect id: {obj['id']}"
            assert obj['name'] == f'object_{i}', f"Object {i} has incorrect name: {obj['name']}"
            assert obj['value'] == i * 2, f"Object {i} has incorrect value: {obj['value']}"
        
        print("\n✅ All tests passed! Checkpoint functionality works correctly.")
        
    except Exception as e:
        print(f"\n❌ Test failed: {type(e).__name__}: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        # Cleanup
        if os.path.exists(checkpoint_file):
            os.unlink(checkpoint_file)
        if os.path.exists(checkpoint_file + ".lock"):
            os.unlink(checkpoint_file + ".lock")
    
    return True

def test_checkpoint_errors():
    """Test checkpoint error handling"""
    print("\n\n--- Testing checkpoint error handling ---")
    
    # Create temporary checkpoint file
    with tempfile.NamedTemporaryFile(delete=False) as f:
        checkpoint_file = f.name
    
    try:
        # Test 1: Load non-existent checkpoint
        print("\nTest 1: Loading non-existent checkpoint")
        unpacker = msgpack.Unpacker()
        try:
            unpacker.load_checkpoint("non_existent_checkpoint.msgpack")
            print("❌ Expected CheckpointError but none was raised")
            return False
        except CheckpointError as e:
            print(f"✅ Correctly raised CheckpointError: {e}")
        
        # Test 2: Corrupted checkpoint file
        print("\nTest 2: Loading corrupted checkpoint file")
        with open(checkpoint_file, 'wb') as f:
            f.write(b"corrupted data")
        
        try:
            unpacker.load_checkpoint(checkpoint_file)
            print("❌ Expected CheckpointError but none was raised")
            return False
        except CheckpointError as e:
            print(f"✅ Correctly raised CheckpointError: {e}")
        
        # Test 3: Lock file handling
        print("\nTest 3: Lock file handling")
        unpacker = msgpack.Unpacker()
        unpacker.feed(msgpack.packb([1, 2, 3]))
        
        # Create lock file manually
        with open(checkpoint_file + ".lock", 'w') as f:
            f.write("12345")
        
        try:
            unpacker.save_checkpoint(checkpoint_file)
            print("❌ Expected CheckpointError but none was raised")
            return False
        except CheckpointError as e:
            print(f"✅ Correctly raised CheckpointError for locked file: {e}")
        
        print("\n✅ All error handling tests passed!")
        return True
        
    finally:
        # Cleanup
        if os.path.exists(checkpoint_file):
            os.unlink(checkpoint_file)
        if os.path.exists(checkpoint_file + ".lock"):
            os.unlink(checkpoint_file + ".lock")

if __name__ == "__main__":
    print("=" * 70)
    print("msgpack Checkpoint Functionality Test")
    print("=" * 70)
    
    # Run tests
    success1 = test_checkpoint_functionality()
    success2 = test_checkpoint_errors()
    
    if success1 and success2:
        print("\n🎉 All tests passed successfully!")
        sys.exit(0)
    else:
        print("\n❌ Some tests failed!")
        sys.exit(1)