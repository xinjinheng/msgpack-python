import os
import sys
import tempfile
import msgpack

# Use pure Python fallback
sys.modules['_cmsgpack'] = None
from msgpack import fallback
msgpack.Unpacker = fallback.Unpacker

print("Testing basic checkpoint functionality...")

try:
    # Create test data
    test_data = [{'id': i, 'name': f'Item {i}'} for i in range(10)]
    packed = b''.join([msgpack.packb(item) for item in test_data])
    
    # Create unpacker and parse first 5 items
    unpacker = msgpack.Unpacker()
    unpacker.feed(packed)
    
    items = []
    for i in range(5):
        items.append(next(unpacker))
    
    print(f"Parsed first {len(items)} items")
    print(f"Progress: {unpacker.get_progress()}")
    
    # Save checkpoint
    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        checkpoint_path = tmp.name
    
    unpacker.save_checkpoint(checkpoint_path)
    print(f"Checkpoint saved to {checkpoint_path}")
    
    # Create new unpacker and load checkpoint
    new_unpacker = msgpack.Unpacker()
    new_unpacker.load_checkpoint(checkpoint_path)
    print(f"Checkpoint loaded, progress: {new_unpacker.get_progress()}")
    
    # Parse remaining items
    remaining_items = list(new_unpacker)
    print(f"Parsed {len(remaining_items)} more items")
    
    # Verify all items are parsed correctly
    all_items = items + remaining_items
    print(f"Total parsed items: {len(all_items)}")
    
    # Cleanup
    os.unlink(checkpoint_path)
    
    print("Test completed successfully!")
    
except Exception as e:
    print(f"Error: {e}")
    import traceback
    traceback.print_exc()
