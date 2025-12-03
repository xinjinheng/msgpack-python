import os
os.environ['MSGPACK_PUREPYTHON'] = '1'

import tempfile
import traceback
import msgpack
from msgpack.exceptions import CheckpointError
from msgpack import fallback

print(f"Using msgpack version: {msgpack.__version__}")
print(f"Using pure Python Unpacker: {msgpack.Unpacker is fallback.Unpacker}")


def test_checkpoint_basic():
    """Basic checkpoint save/restore test"""
    # Create test data
    test_data = [
        {"key1": "value1", "key2": 123},
        [1, 2, 3, 4, 5],
        "hello world",
        3.14159,
        True,
        None
    ]
    
    packed = b''.join([msgpack.packb(item) for item in test_data])
    
    # Create temporary checkpoint file
    with tempfile.NamedTemporaryFile(delete=False, suffix='.mpkckpt') as f:
        checkpoint_file = f.name
    
    try:
        # First pass: unpack first 3 items and save checkpoint
        unpacker = msgpack.Unpacker()
        unpacker.feed(packed[:100])
        
        results = []
        for i in range(3):
            results.append(unpacker.unpack())
        
        assert len(results) == 3
        assert results == test_data[:3]
        
        # Save checkpoint
        unpacker.save_checkpoint(checkpoint_file)
        
        # Create new unpacker and load checkpoint
        unpacker2 = msgpack.Unpacker()
        unpacker2.load_checkpoint(checkpoint_file)
        
        # Continue unpacking remaining items
        results2 = results.copy()
        while True:
            try:
                results2.append(unpacker2.unpack())
            except msgpack.OutOfData:
                break
        
        assert results2 == test_data
        
        # Check progress
        progress = unpacker2.get_progress()
        assert progress[0] == 6
        
    finally:
        os.unlink(checkpoint_file)


def test_checkpoint_corrupted():
    """Test corrupted checkpoint file"""
    with tempfile.NamedTemporaryFile(delete=False, suffix='.mpkckpt') as f:
        f.write(b'corrupted data')
        checkpoint_file = f.name
    
    try:
        unpacker = msgpack.Unpacker()
        try:
            unpacker.load_checkpoint(checkpoint_file)
            assert False, "Expected CheckpointError"
        except CheckpointError as e:
            assert "checksum mismatch" in str(e)
    finally:
        os.unlink(checkpoint_file)


def test_checkpoint_version_mismatch():
    """Test checkpoint version mismatch"""
    # Create invalid checkpoint with wrong version
    checkpoint = {
        "version": "2.0",
        "config": {},
        "state": {},
        "hooks": {}
    }
    
    with tempfile.NamedTemporaryFile(delete=False, suffix='.mpkckpt') as f:
        packed = msgpack.packb(checkpoint)
        f.write(b'\x00'*32)  # dummy checksum
        f.write(packed)
        checkpoint_file = f.name
    
    try:
        unpacker = msgpack.Unpacker()
        try:
            unpacker.load_checkpoint(checkpoint_file)
            assert False, "Expected CheckpointError"
        except CheckpointError as e:
            assert "Unsupported checkpoint version" in str(e)
    finally:
        os.unlink(checkpoint_file)


def test_checkpoint_with_hooks():
    """Test checkpoint with custom hooks"""
    def my_object_hook(d):
        return f"Hooked: {d}"
    
    test_data = [{"key": "value"}]
    packed = msgpack.packb(test_data[0])
    
    with tempfile.NamedTemporaryFile(delete=False, suffix='.mpkckpt') as f:
        checkpoint_file = f.name
    
    try:
        unpacker = msgpack.Unpacker(object_hook=my_object_hook)
        unpacker.feed(packed[:10])
        unpacker.save_checkpoint(checkpoint_file)
        
        unpacker2 = msgpack.Unpacker()
        unpacker2.load_checkpoint(checkpoint_file)
        
        result = unpacker2.unpack()
        assert result == "Hooked: {'key': 'value'}"
        
    finally:
        os.unlink(checkpoint_file)


def test_checkpoint_large_buffer():
    """Test checkpoint with large unparsed buffer"""
    # Create large test data
    test_data = [f"item_{i}" for i in range(1000)]
    packed = b''.join([msgpack.packb(item) for item in test_data])
    
    with tempfile.NamedTemporaryFile(delete=False, suffix='.mpkckpt') as f:
        checkpoint_file = f.name
    
    try:
        unpacker = msgpack.Unpacker(max_buffer_size=1024*1024)
        unpacker.feed(packed)
        
        # Unpack first 500 items
        results = []
        for i in range(500):
            results.append(unpacker.unpack())
        
        assert len(results) == 500
        assert results == test_data[:500]
        
        # Save checkpoint
        unpacker.save_checkpoint(checkpoint_file)
        
        # Restore and continue
        unpacker2 = msgpack.Unpacker()
        unpacker2.load_checkpoint(checkpoint_file)
        
        for i in range(500, 1000):
            results.append(unpacker2.unpack())
        
        assert len(results) == 1000
        assert results == test_data
        
    finally:
        os.unlink(checkpoint_file)


if __name__ == '__main__':
    print("Running checkpoint tests...")
    test_checkpoint_basic()
    print("✓ Basic checkpoint test passed")
    
    test_checkpoint_corrupted()
    print("✓ Corrupted checkpoint test passed")
    
    test_checkpoint_version_mismatch()
    print("✓ Version mismatch test passed")
    
    test_checkpoint_with_hooks()
    print("✓ Checkpoint with hooks test passed")
    
    test_checkpoint_large_buffer()
    print("✓ Large buffer checkpoint test passed")
    
    print("\nAll tests passed!")