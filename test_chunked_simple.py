#!/usr/bin/env python

import zlib
import hashlib
from io import BytesIO
from msgpack.chunked import ChunkedUnpacker, ChunkedPacker
from msgpack.exceptions import ChunkVerifyError

print("Testing ChunkedPacker and ChunkedUnpacker...")

# Test basic functionality
test_data = {
    'key1': 'value1',
    'key2': [1, 2, 3, 4],
    'key3': {'a': 1, 'b': 2},
}

# Create chunked packer and unpacker
packer = ChunkedPacker(chunk_size=1024)
unpacker = ChunkedUnpacker()

# Pack data
chunks = list(packer.pack(test_data))
print(f"Packed into {len(chunks)} chunks")

# Unpack data
for chunk in chunks:
    unpacker.feed(chunk)

result = list(unpacker)
print(f"Unpacked result: {result}")
print(f"Result matches original: {result == [test_data]}")

print("\nAll tests completed!")