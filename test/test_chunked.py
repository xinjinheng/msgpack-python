#!/usr/bin/env python

import zlib
import pytest
import hashlib
from io import BytesIO
from msgpack.chunked import ChunkedUnpacker, ChunkedPacker
from msgpack.exceptions import ChunkVerifyError


def test_chunked_pack_unpack():
    """Test basic chunked packing and unpacking"""
    test_data = {
        'key1': 'value1',
        'key2': [1, 2, 3, 4],
        'key3': {'a': 1, 'b': 2},
        'key4': b'hello world',
        'key5': None,
        'key6': True,
        'key7': False,
    }
    
    # Test with different chunk sizes
    for chunk_size in [1024, 4096, 8192]:
        for verify_algorithm in ['crc32', 'md5', 'sha1']:
            # Pack with chunked packer
            packer = ChunkedPacker(chunk_size=chunk_size, verify_algorithm=verify_algorithm)
            chunks = list(packer.pack(test_data))
            
            # Unpack with chunked unpacker
            unpacker = ChunkedUnpacker(verify_algorithm=verify_algorithm)
            for chunk in chunks:
                unpacker.feed(chunk)
            
            result = list(unpacker)
            assert len(result) == 1
            assert result[0] == test_data


def test_chunk_verification():
    """Test chunk verification fails when data is corrupted"""
    test_data = {'key': 'value' * 1000}
    
    # Pack data
    packer = ChunkedPacker(chunk_size=1024, verify_algorithm='crc32')
    chunks = list(packer.pack(test_data))
    
    # Corrupt the first chunk
    corrupted_chunk = chunks[0][:4] + b'\x00\x00\x00\x00' + chunks[0][8:]
    
    # Try to unpack corrupted data
    unpacker = ChunkedUnpacker(verify_algorithm='crc32')
    unpacker.feed(corrupted_chunk)
    
    with pytest.raises(ChunkVerifyError):
        list(unpacker)


def test_breakpoint_resume():
    """Test breakpoint resume functionality"""
    test_data = [{'key': f'value{i}'} for i in range(100)]
    
    # Pack data
    packer = ChunkedPacker(chunk_size=1024, verify_algorithm='crc32')
    chunks = []
    for item in test_data:
        chunks.extend(packer.pack(item))
    
    # Simulate partial unpacking
    breakpoint_info = None
    def save_breakpoint(info):
        nonlocal breakpoint_info
        breakpoint_info = info
    
    unpacker = ChunkedUnpacker(breakpoint_callback=save_breakpoint, verify_algorithm='crc32')
    
    # Feed only first 3 chunks
    for i in range(3):
        unpacker.feed(chunks[i])
    
    # Get partial result
    partial_result = list(unpacker)
    assert len(partial_result) > 0
    
    # Save breakpoint
    assert breakpoint_info is not None
    
    # Create new unpacker with breakpoint
    new_unpacker = ChunkedUnpacker(verify_algorithm='crc32')
    new_unpacker.breakpoint = breakpoint_info
    
    # Feed remaining chunks
    for i in range(3, len(chunks)):
        new_unpacker.feed(chunks[i])
    
    # Get complete result
    complete_result = partial_result + list(new_unpacker)
    assert len(complete_result) == len(test_data)
    assert all(a == b for a, b in zip(complete_result, test_data))


def test_invalid_chunk_size():
    """Test invalid chunk size raises ValueError"""
    with pytest.raises(ValueError, match="chunk_size must be between 1MB and 64MB"):
        ChunkedPacker(chunk_size=512 * 1024)
    
    with pytest.raises(ValueError, match="chunk_size must be between 1MB and 64MB"):
        ChunkedPacker(chunk_size=65 * 1024 * 1024)


def test_invalid_verify_algorithm():
    """Test invalid verify algorithm raises ValueError"""
    with pytest.raises(ValueError, match="verify_algorithm must be one of"):
        ChunkedPacker(verify_algorithm='invalid')
    
    with pytest.raises(ValueError, match="verify_algorithm must be one of"):
        ChunkedUnpacker(verify_algorithm='invalid')


if __name__ == '__main__':
    test_chunked_pack_unpack()
    test_chunk_verification()
    test_breakpoint_resume()
    test_invalid_chunk_size()
    test_invalid_verify_algorithm()
    print("All tests passed!")