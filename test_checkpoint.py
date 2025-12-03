import msgpack
import os

# Create some test data
data = [{'id': 1, 'name': 'Alice'}, {'id': 2, 'name': 'Bob'}, {'id': 3, 'name': 'Charlie'}]

# Pack the data
packed_data = msgpack.packb(data)

# Test 1: Basic checkpointing
print("Test 1: Basic checkpointing")

# Create an unpacker and feed the data
unpacker = msgpack.Unpacker()
unpacker.feed(packed_data)

# Unpack the first object
obj1 = next(unpacker)
print(f"Unpacked first object: {obj1}")

# Save checkpoint
checkpoint_file = "test_checkpoint.msgpack"
unpacker.save_checkpoint(checkpoint_file)
print(f"Saved checkpoint to {checkpoint_file}")

# Create a new unpacker and load the checkpoint
new_unpacker = msgpack.Unpacker()
new_unpacker.load_checkpoint(checkpoint_file)
print(f"Loaded checkpoint from {checkpoint_file}")

# Unpack the remaining objects
remaining_objects = list(new_unpacker)
print(f"Unpacked remaining objects: {remaining_objects}")

# Clean up
os.unlink(checkpoint_file)

# Test 2: Checkpoint with partial buffer
print("\nTest 2: Checkpoint with partial buffer")

# Create a larger test data set
large_data = [{'id': i, 'name': f'User {i}'} for i in range(100)]

# Pack the data
packed_large_data = msgpack.packb(large_data)

# Create an unpacker and feed only part of the data
unpacker2 = msgpack.Unpacker()
part1 = packed_large_data[:len(packed_large_data)//2]
unpacker2.feed(part1)

# Unpack some objects
for i in range(10):
    obj = next(unpacker2)
    print(f"Unpacked object {i+1}: {obj}")

# Save checkpoint
checkpoint_file2 = "test_checkpoint2.msgpack"
unpacker2.save_checkpoint(checkpoint_file2)
print(f"Saved checkpoint to {checkpoint_file2}")

# Create a new unpacker and load the checkpoint
new_unpacker2 = msgpack.Unpacker()
new_unpacker2.load_checkpoint(checkpoint_file2)
print(f"Loaded checkpoint from {checkpoint_file2}")

# Feed the remaining data
part2 = packed_large_data[len(packed_large_data)//2:]
new_unpacker2.feed(part2)

# Unpack all remaining objects
remaining_objects2 = list(new_unpacker2)
print(f"Unpacked {len(remaining_objects2)} remaining objects")

# Verify that we got all objects
assert len(remaining_objects2) == 90, f"Expected 90 remaining objects, got {len(remaining_objects2)}"

# Clean up
os.unlink(checkpoint_file2)

print("\nAll tests passed!")