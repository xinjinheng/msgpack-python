#!/usr/bin/env python3
"""
Simple test for checkpoint functionality
"""
import msgpack
import tempfile
import os

# Set pure Python mode
test_data = [
    {'id': 1, 'name': 'Alice', 'age': 30},
    {'id': 2, 'name': 'Bob', 'age': 25},
    {'id': 3, 'name': 'Charlie', 'age': 35},
    {'id': 4, 'name': 'David', 'age': 40},
    {'id': 5, 'name': 'Eve', 'age': 28},
]

packed_data = msgpack.packb(test_data)

print("Testing checkpoint functionality...")
print(f"Packed data size: {len(packed_data)} bytes")

# Test 1: Basic unpacking
print("\nTest 1: Basic unpacking")
unpacker = msgpack.Unpacker()
unpacker.feed(packed_data)

for i, obj in enumerate(unpacker):
    print(f"  Unpacked object {i+1}: {obj}")
    if i == 2:  # Stop after 3rd object
        break

progress = unpacker.get_progress()
print(f"  Progress after 3 objects: {progress}")
stats = unpacker.get_statistics()
print(f"  Statistics: {stats}")

# Test 2: Save and load checkpoint
print("\nTest 2: Save and load checkpoint")
with tempfile.NamedTemporaryFile(delete=False, suffix='.chk') as f:
    chk_path = f.name

print(f"  Saving checkpoint to: {chk_path}")
unpacker.save_checkpoint(chk_path)

# Create new unpacker and load checkpoint
print("  Loading checkpoint...")
unpacker2 = msgpack.Unpacker()
unpacker2.load_checkpoint(chk_path)

print("  Resuming unpacking...")
for i, obj in enumerate(unpacker2, start=3):
    print(f"  Unpacked object {i+1}: {obj}")

# Cleanup
os.unlink(chk_path)

print("\nTest completed successfully!")
