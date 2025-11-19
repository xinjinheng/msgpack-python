#cython: embedsignature=True, c_string_encoding=ascii, language_level=3
#cython: freethreading_compatible = True

"""
MessagePack streaming extensions for incremental compression and encryption
"""

import cython
from cpython cimport *
from libc.stdlib cimport malloc, free, calloc, realloc
from libc.string cimport memset, memcpy, memcmp
from libc.time cimport time
from libc.stdint cimport uint64_t, uint32_t, uint8_t
from libc.stdio cimport sprintf

# Include the C header
cdef extern from "_stream_extensions.h":
    # Error codes
    cdef int MSGPACK_STREAM_OK
    cdef int MSGPACK_STREAM_ERROR
    cdef int MSGPACK_STREAM_NOT_SUPPORTED
    cdef int MSGPACK_STREAM_INVALID_PARAM
    
    # Constants
    cdef int MSGPACK_STREAM_VERSION
    cdef int MSGPACK_STREAM_MAX_COMPRESSION_LEVEL
    cdef int MSGPACK_STREAM_MIN_COMPRESSION_LEVEL
    cdef int MSGPACK_STREAM_DEFAULT_COMPRESSION_LEVEL
    
    # Compression algorithms
    ctypedef enum msgpack_compression_algorithm_t:
        MSGPACK_COMPRESSION_NONE
        MSGPACK_COMPRESSION_LZ77
        MSGPACK_COMPRESSION_LZ4
        MSGPACK_COMPRESSION_ZSTD
    
    # Encryption algorithms
    ctypedef enum msgpack_encryption_algorithm_t:
        MSGPACK_ENCRYPTION_NONE
        MSGPACK_ENCRYPTION_AES_GCM
        MSGPACK_ENCRYPTION_CHACHA20_POLY1305
    
    # Extension header flags
    cdef int MSGPACK_EXT_FLAG_COMPRESSED
    cdef int MSGPACK_EXT_FLAG_ENCRYPTED
    cdef int MSGPACK_EXT_FLAG_INCREMENTAL
    cdef int MSGPACK_EXT_FLAG_VERSIONED
    
    # Extension header
    ctypedef struct msgpack_extension_header_t:
        uint8_t version
        uint8_t flags
        uint8_t compression
        uint8_t compression_level
        uint8_t encryption
        uint32_t timestamp
        uint8_t mac[16]
        uint32_t original_size
        uint32_t compressed_size
    
    # Data fingerprint
    ctypedef struct msgpack_data_fingerprint_t:
        uint64_t hash
        uint32_t size
        PyObject* data
        msgpack_data_fingerprint_t* next
    
    # Bloom filter
    ctypedef struct msgpack_bloom_filter_t:
        uint64_t* bitset
        size_t bitset_size
        size_t hash_count
    
    # Fingerprint dictionary
    ctypedef struct msgpack_fingerprint_dict_t:
        msgpack_bloom_filter_t bloom_filter
        msgpack_data_fingerprint_t* hash_table[256]
        size_t size
        size_t max_size
    
    # Compression context
    ctypedef struct msgpack_compression_context_t:
        msgpack_compression_algorithm_t algo
        int level
        void* internal
    
    # Encryption context
    ctypedef struct msgpack_encryption_context_t:
        msgpack_encryption_algorithm_t algo
        uint8_t key[32]
        uint8_t nonce[16]
        void* internal
    
    # Streaming extensions context
    ctypedef struct msgpack_stream_extensions_context_t:
        msgpack_fingerprint_dict_t fingerprint_dict
        msgpack_compression_context_t compression_ctx
        msgpack_encryption_context_t encryption_ctx
        bint enable_incremental
        bint enable_compression
        bint enable_encryption
        PyObject* sensitive_fields

###############################################################################
# Utility functions
###############################################################################

cdef uint64_t msgpack_stream_hash(const char* data, size_t size) nogil:
    """FNV-1a hash function"""
    cdef uint64_t hash = 14695981039346656037ULL
    cdef size_t i
    for i in range(size):
        hash ^= <uint8_t>data[i]
        hash *= 1099511628211ULL
    return hash

cdef int msgpack_stream_generate_nonce(uint8_t* nonce, size_t size) nogil:
    """Generate a random nonce"""
    # Simple pseudo-random number generator for nonce generation
    # In a real implementation, this should use a cryptographically secure PRNG
    cdef uint64_t seed = <uint64_t>time(NULL) + <uint64_t>nonce
    cdef size_t i
    for i in range(size):
        seed = (seed * 1103515245 + 12345) & 0xffffffff
        nonce[i] = <uint8_t>(seed >> 16)
    return MSGPACK_STREAM_OK

###############################################################################
# Bloom filter implementation
###############################################################################

cdef int msgpack_bloom_filter_init(msgpack_bloom_filter_t* filter, size_t estimated_size, double false_positive_rate) nogil:
    """Initialize a bloom filter"""
    if filter == NULL or estimated_size == 0 or false_positive_rate <= 0 or false_positive_rate >= 1:
        return MSGPACK_STREAM_INVALID_PARAM
    
    # Calculate optimal bitset size
    cdef double ln2 = 0.69314718056
    cdef double m = (-estimated_size * cython.log(false_positive_rate)) / (ln2 * ln2)
    filter.bitset_size = <size_t>((m + 63) // 64) * 64  # Round up to multiple of 64
    
    # Calculate optimal hash count
    filter.hash_count = <size_t>((m / estimated_size) * ln2)
    if filter.hash_count == 0:
        filter.hash_count = 1
    
    # Allocate bitset
    filter.bitset = <uint64_t*>calloc(filter.bitset_size // 64, sizeof(uint64_t))
    if filter.bitset == NULL:
        return MSGPACK_STREAM_ERROR
    
    return MSGPACK_STREAM_OK

cdef void msgpack_bloom_filter_destroy(msgpack_bloom_filter_t* filter) nogil:
    """Destroy a bloom filter"""
    if filter == NULL or filter.bitset == NULL:
        return
    free(filter.bitset)
    filter.bitset = NULL

cdef int msgpack_bloom_filter_add(msgpack_bloom_filter_t* filter, uint64_t hash) nogil:
    """Add a hash to the bloom filter"""
    if filter == NULL or filter.bitset == NULL:
        return MSGPACK_STREAM_ERROR
    
    cdef size_t i
    cdef uint64_t h = hash
    for i in range(filter.hash_count):
        cdef size_t bit_pos = h % filter.bitset_size
        filter.bitset[bit_pos // 64] |= (1ULL << (bit_pos % 64))
        h = h * 1099511628211ULL  # Next hash
    
    return MSGPACK_STREAM_OK

cdef bool msgpack_bloom_filter_contains(msgpack_bloom_filter_t* filter, uint64_t hash) nogil:
    """Check if a hash is in the bloom filter"""
    if filter == NULL or filter.bitset == NULL:
        return False
    
    cdef size_t i
    cdef uint64_t h = hash
    for i in range(filter.hash_count):
        cdef size_t bit_pos = h % filter.bitset_size
        if not (filter.bitset[bit_pos // 64] & (1ULL << (bit_pos % 64))):
            return False
        h = h * 1099511628211ULL  # Next hash
    
    return True

###############################################################################
# Fingerprint dictionary implementation
###############################################################################

cdef int msgpack_fingerprint_dict_init(msgpack_fingerprint_dict_t* dict, size_t max_size):
    """Initialize a fingerprint dictionary"""
    if dict == NULL or max_size == 0:
        return MSGPACK_STREAM_INVALID_PARAM
    
    # Initialize bloom filter
    if msgpack_bloom_filter_init(&dict.bloom_filter, max_size, 0.01) != MSGPACK_STREAM_OK:
        return MSGPACK_STREAM_ERROR
    
    # Initialize hash table
    memset(dict.hash_table, 0, sizeof(dict.hash_table))
    dict.size = 0
    dict.max_size = max_size
    
    return MSGPACK_STREAM_OK

cdef void msgpack_fingerprint_dict_destroy(msgpack_fingerprint_dict_t* dict):
    """Destroy a fingerprint dictionary"""
    if dict == NULL:
        return
    
    # Destroy bloom filter
    msgpack_bloom_filter_destroy(&dict.bloom_filter)
    
    # Destroy hash table entries
    cdef size_t i
    cdef msgpack_data_fingerprint_t* entry
    cdef msgpack_data_fingerprint_t* next_entry
    
    for i in range(256):
        entry = dict.hash_table[i]
        while entry != NULL:
            next_entry = entry.next
            Py_DECREF(entry.data)  # Decrease Python object reference count
            free(entry)
            entry = next_entry
        dict.hash_table[i] = NULL
    
    dict.size = 0
    dict.max_size = 0

cdef PyObject* msgpack_fingerprint_dict_lookup(msgpack_fingerprint_dict_t* dict, const char* data, size_t size, uint64_t* hash_out):
    """Lookup data in the fingerprint dictionary"""
    if dict == NULL or data == NULL:
        if hash_out != NULL:
            hash_out[0] = 0
        return NULL
    
    # Calculate hash
    cdef uint64_t hash_val = msgpack_stream_hash(data, size)
    if hash_out != NULL:
        hash_out[0] = hash_val
    
    # Check bloom filter first
    if not msgpack_bloom_filter_contains(&dict.bloom_filter, hash_val):
        return NULL
    
    # Check hash table
    cdef size_t bucket = <size_t>(hash_val & 0xff)  # Use last 8 bits for bucket index
    cdef msgpack_data_fingerprint_t* entry = dict.hash_table[bucket]
    
    while entry != NULL:
        if entry.hash == hash_val and entry.size == size:
            # Verify data integrity
            if memcmp(data, <const char*>PyBytes_AS_STRING(entry.data), size) == 0:
                Py_INCREF(entry.data)  # Increase reference count before returning
                return entry.data
        entry = entry.next
    
    return NULL

cdef int msgpack_fingerprint_dict_add(msgpack_fingerprint_dict_t* dict, const char* data, size_t size, PyObject* obj, uint64_t hash):
    """Add data to the fingerprint dictionary"""
    if dict == NULL or data == NULL or obj == NULL or dict.size >= dict.max_size:
        return MSGPACK_STREAM_ERROR
    
    # Add to bloom filter
    if msgpack_bloom_filter_add(&dict.bloom_filter, hash) != MSGPACK_STREAM_OK:
        return MSGPACK_STREAM_ERROR
    
    # Add to hash table
    cdef size_t bucket = <size_t>(hash & 0xff)  # Use last 8 bits for bucket index
    
    # Create new entry
    cdef msgpack_data_fingerprint_t* entry = <msgpack_data_fingerprint_t*>malloc(sizeof(msgpack_data_fingerprint_t))
    if entry == NULL:
        return MSGPACK_STREAM_ERROR
    
    # Initialize entry
    entry.hash = hash
    entry.size = size
    Py_INCREF(obj)  # Increase reference count
    entry.data = obj
    entry.next = dict.hash_table[bucket]
    
    # Add to bucket
    dict.hash_table[bucket] = entry
    dict.size += 1
    
    return MSGPACK_STREAM_OK

cdef void msgpack_fingerprint_dict_clear(msgpack_fingerprint_dict_t* dict):
    """Clear all entries in the fingerprint dictionary"""
    if dict == NULL:
        return
    
    # Clear hash table
    cdef size_t i
    cdef msgpack_data_fingerprint_t* entry
    cdef msgpack_data_fingerprint_t* next_entry
    
    for i in range(256):
        entry = dict.hash_table[i]
        while entry != NULL:
            next_entry = entry.next
            Py_DECREF(entry.data)
            free(entry)
            entry = next_entry
        dict.hash_table[i] = NULL
    
    dict.size = 0

###############################################################################
# Compression implementation (simple LZ77 variant)
###############################################################################

cdef int msgpack_compression_init(msgpack_compression_context_t* ctx, msgpack_compression_algorithm_t algo, int level):
    """Initialize compression context"""
    if ctx == NULL or level < MSGPACK_STREAM_MIN_COMPRESSION_LEVEL or level > MSGPACK_STREAM_MAX_COMPRESSION_LEVEL:
        return MSGPACK_STREAM_INVALID_PARAM
    
    ctx.algo = algo
    ctx.level = level
    ctx.internal = NULL
    
    # For LZ77, no internal context is needed
    return MSGPACK_STREAM_OK

cdef int msgpack_compression_compress(msgpack_compression_context_t* ctx, const char* input, size_t input_size, char** output, size_t* output_size):
    """Compress data using the specified algorithm"""
    if ctx == NULL or input == NULL or output == NULL or output_size == NULL:
        return MSGPACK_STREAM_INVALID_PARAM
    
    if ctx.algo == MSGPACK_COMPRESSION_NONE:
        # No compression, just copy data
        *output = <char*>malloc(input_size)
        if *output == NULL:
            return MSGPACK_STREAM_ERROR
        memcpy(*output, input, input_size)
        *output_size = input_size
        return MSGPACK_STREAM_OK
    
    elif ctx.algo == MSGPACK_COMPRESSION_LZ77:
        # Simple LZ77 compression implementation
        cdef size_t pos = 0
        cdef size_t output_pos = 0
        cdef size_t window_size = 256  # Fixed window size
        cdef size_t max_match_len = 16  # Fixed max match length
        
        # Allocate output buffer (worst case: same as input size)
        *output = <char*>malloc(input_size)
        if *output == NULL:
            return MSGPACK_STREAM_ERROR
        
        while pos < input_size:
            cdef size_t match_pos = 0
            cdef size_t match_len = 0
            
            # Look for matches in the sliding window
            cdef size_t window_start = pos - window_size if pos > window_size else 0
            cdef size_t i
            
            for i in range(window_start, pos):
                cdef size_t current_match_len = 0
                
                while (pos + current_match_len < input_size and 
                       input[i + current_match_len] == input[pos + current_match_len] and 
                       current_match_len < max_match_len):
                    current_match_len += 1
                
                if current_match_len > match_len:
                    match_len = current_match_len
                    match_pos = i
            
            if match_len >= 3:  # Only encode matches of 3+ bytes
                # Calculate offset from current position
                cdef uint8_t offset = <uint8_t>(pos - match_pos)
                
                # Encode as (offset << 4) | match_len-3
                (*output)[output_pos] = <char>((offset << 4) | (match_len - 3))
                output_pos += 1
                pos += match_len
            else:
                # Encode as literal byte
                (*output)[output_pos] = input[pos]
                output_pos += 1
                pos += 1
        
        *output_size = output_pos
        
        # Reallocate output buffer to actual size
        *output = <char*>realloc(*output, output_pos)
        if *output == NULL:
            return MSGPACK_STREAM_ERROR
        
        return MSGPACK_STREAM_OK
    
    else:
        return MSGPACK_STREAM_NOT_SUPPORTED

cdef int msgpack_compression_decompress(msgpack_compression_context_t* ctx, const char* input, size_t input_size, char** output, size_t* output_size):
    """Decompress data using the specified algorithm"""
    if ctx == NULL or input == NULL or output == NULL or output_size == NULL:
        return MSGPACK_STREAM_INVALID_PARAM
    
    if ctx.algo == MSGPACK_COMPRESSION_NONE:
        # No compression, just copy data
        *output = <char*>malloc(input_size)
        if *output == NULL:
            return MSGPACK_STREAM_ERROR
        memcpy(*output, input, input_size)
        *output_size = input_size
        return MSGPACK_STREAM_OK
    
    elif ctx.algo == MSGPACK_COMPRESSION_LZ77:
        # Simple LZ77 decompression implementation
        cdef size_t pos = 0
        cdef size_t output_pos = 0
        cdef size_t window_size = 256
        
        # Allocate output buffer (initial guess: 2x input size)
        cdef size_t initial_output_size = input_size * 2
        *output = <char*>malloc(initial_output_size)
        if *output == NULL:
            return MSGPACK_STREAM_ERROR
        
        while pos < input_size:
            # Check if output buffer needs resizing
            if output_pos + 256 > initial_output_size:
                initial_output_size *= 2
                *output = <char*>realloc(*output, initial_output_size)
                if *output == NULL:
                    return MSGPACK_STREAM_ERROR
            
            cdef uint8_t byte = <uint8_t>input[pos]
            
            if byte & 0xf0 != 0:  # Match
                cdef uint8_t offset = (byte >> 4)
                cdef uint8_t match_len = (byte & 0x0f) + 3
                
                # Calculate source position
                cdef size_t source_pos = output_pos - offset
                
                # Copy match
                cdef size_t i
                for i in range(match_len):
                    (*output)[output_pos] = (*output)[source_pos + i]
                    output_pos += 1
                
                pos += 1
            else:  # Literal
                (*output)[output_pos] = input[pos]
                output_pos += 1
                pos += 1
        
        *output_size = output_pos
        
        # Reallocate output buffer to actual size
        *output = <char*>realloc(*output, output_pos)
        if *output == NULL:
            return MSGPACK_STREAM_ERROR
        
        return MSGPACK_STREAM_OK
    
    else:
        return MSGPACK_STREAM_NOT_SUPPORTED

cdef void msgpack_compression_destroy(msgpack_compression_context_t* ctx):
    """Destroy compression context"""
    if ctx == NULL:
        return
    
    # For LZ77, no internal context to free
    ctx.internal = NULL

###############################################################################
# Encryption implementation (placeholder)
###############################################################################

cdef int msgpack_encryption_init(msgpack_encryption_context_t* ctx, msgpack_encryption_algorithm_t algo, const uint8_t* key, size_t key_size, const uint8_t* nonce, size_t nonce_size):
    """Initialize encryption context"""
    if ctx == NULL or key == NULL or nonce == NULL:
        return MSGPACK_STREAM_INVALID_PARAM
    
    ctx.algo = algo
    
    # Copy key (only 256-bit keys are supported)
    memset(ctx.key, 0, sizeof(ctx.key))
    if key_size > sizeof(ctx.key):
        key_size = sizeof(ctx.key)
    memcpy(ctx.key, key, key_size)
    
    # Copy nonce (only 128-bit nonces are supported)
    memset(ctx.nonce, 0, sizeof(ctx.nonce))
    if nonce_size > sizeof(ctx.nonce):
        nonce_size = sizeof(ctx.nonce)
    memcpy(ctx.nonce, nonce, nonce_size)
    
    ctx.internal = NULL
    
    return MSGPACK_STREAM_OK

cdef int msgpack_encryption_encrypt(msgpack_encryption_context_t* ctx, const char* input, size_t input_size, char** output, size_t* output_size):
    """Encrypt data using the specified algorithm"""
    if ctx == NULL or input == NULL or output == NULL or output_size == NULL:
        return MSGPACK_STREAM_INVALID_PARAM
    
    if ctx.algo == MSGPACK_ENCRYPTION_NONE:
        # No encryption, just copy data
        *output = <char*>malloc(input_size)
        if *output == NULL:
            return MSGPACK_STREAM_ERROR
        memcpy(*output, input, input_size)
        *output_size = input_size
        return MSGPACK_STREAM_OK
    
    # TODO: Implement actual encryption algorithms (AES-GCM, ChaCha20-Poly1305)
    # For now, use a simple XOR encryption for demonstration purposes
    *output = <char*>malloc(input_size)
    if *output == NULL:
        return MSGPACK_STREAM_ERROR
    
    cdef size_t i
    for i in range(input_size):
        (*output)[i] = input[i] ^ ctx.key[i % 32]
    
    *output_size = input_size
    return MSGPACK_STREAM_OK

cdef int msgpack_encryption_decrypt(msgpack_encryption_context_t* ctx, const char* input, size_t input_size, char** output, size_t* output_size):
    """Decrypt data using the specified algorithm"""
    if ctx == NULL or input == NULL or output == NULL or output_size == NULL:
        return MSGPACK_STREAM_INVALID_PARAM
    
    if ctx.algo == MSGPACK_ENCRYPTION_NONE:
        # No encryption, just copy data
        *output = <char*>malloc(input_size)
        if *output == NULL:
            return MSGPACK_STREAM_ERROR
        memcpy(*output, input, input_size)
        *output_size = input_size
        return MSGPACK_STREAM_OK
    
    # TODO: Implement actual encryption algorithms (AES-GCM, ChaCha20-Poly1305)
    # For now, use a simple XOR decryption for demonstration purposes
    *output = <char*>malloc(input_size)
    if *output == NULL:
        return MSGPACK_STREAM_ERROR
    
    cdef size_t i
    for i in range(input_size):
        (*output)[i] = input[i] ^ ctx.key[i % 32]
    
    *output_size = input_size
    return MSGPACK_STREAM_OK

cdef void msgpack_encryption_destroy(msgpack_encryption_context_t* ctx):
    """Destroy encryption context"""
    if ctx == NULL:
        return
    
    # Clean up internal context if needed
    if ctx.internal != NULL:
        free(ctx.internal)
        ctx.internal = NULL

###############################################################################
# Streaming extensions context implementation
###############################################################################

def _create_stream_extensions_context(**kwargs):
    """Create a new streaming extensions context"""
    cdef msgpack_stream_extensions_context_t* ctx = <msgpack_stream_extensions_context_t*>malloc(sizeof(msgpack_stream_extensions_context_t))
    if ctx == NULL:
        raise MemoryError("Unable to allocate streaming extensions context")
    
    # Initialize context
    ctx.enable_incremental = kwargs.get('enable_incremental', True)
    ctx.enable_compression = kwargs.get('enable_compression', True)
    ctx.enable_encryption = kwargs.get('enable_encryption', True)
    ctx.sensitive_fields = kwargs.get('sensitive_fields', None)
    
    # Initialize fingerprint dictionary
    if msgpack_fingerprint_dict_init(&ctx.fingerprint_dict, 100000) != MSGPACK_STREAM_OK:
        free(ctx)
        raise MemoryError("Unable to initialize fingerprint dictionary")
    
    # Initialize compression context
    cdef msgpack_compression_algorithm_t compression_algo = kwargs.get('compression', MSGPACK_COMPRESSION_LZ77)
    cdef int compression_level = kwargs.get('compression_level', MSGPACK_STREAM_DEFAULT_COMPRESSION_LEVEL)
    if msgpack_compression_init(&ctx.compression_ctx, compression_algo, compression_level) != MSGPACK_STREAM_OK:
        msgpack_fingerprint_dict_destroy(&ctx.fingerprint_dict)
        free(ctx)
        raise ValueError("Unable to initialize compression context")
    
    # Initialize encryption context
    cdef msgpack_encryption_algorithm_t encryption_algo = kwargs.get('encryption', MSGPACK_ENCRYPTION_NONE)
    cdef uint8_t key[32] = {0}  # Default key (in real usage, should be provided by user)
    cdef uint8_t nonce[16] = {0}  # Default nonce (in real usage, should be generated randomly)
    if msgpack_encryption_init(&ctx.encryption_ctx, encryption_algo, key, sizeof(key), nonce, sizeof(nonce)) != MSGPACK_STREAM_OK:
        msgpack_compression_destroy(&ctx.compression_ctx)
        msgpack_fingerprint_dict_destroy(&ctx.fingerprint_dict)
        free(ctx)
        raise ValueError("Unable to initialize encryption context")
    
    # Wrap context in a Python object
    return <PyObject*>ctx


def _destroy_stream_extensions_context(object ctx_obj):
    """Destroy a streaming extensions context"""
    cdef msgpack_stream_extensions_context_t* ctx = <msgpack_stream_extensions_context_t*>ctx_obj
    
    if ctx == NULL:
        return
    
    # Destroy encryption context
    msgpack_encryption_destroy(&ctx.encryption_ctx)
    
    # Destroy compression context
    msgpack_compression_destroy(&ctx.compression_ctx)
    
    # Destroy fingerprint dictionary
    msgpack_fingerprint_dict_destroy(&ctx.fingerprint_dict)
    
    # Free context memory
    free(ctx)


def _pack_stream_extensions(object ctx_obj, object data):
    """Pack data with streaming extensions"""
    cdef msgpack_stream_extensions_context_t* ctx = <msgpack_stream_extensions_context_t*>ctx_obj
    cdef const char* input_data
    cdef size_t input_size
    cdef char* compressed_data = NULL
    cdef size_t compressed_size = 0
    cdef char* encrypted_data = NULL
    cdef size_t encrypted_size = 0
    cdef char* output_data = NULL
    cdef size_t output_size = 0
    cdef msgpack_extension_header_t header
    cdef uint64_t data_hash
    cdef PyObject* existing_data
    
    # Convert input to bytes
    if not PyBytes_Check(data):
        data = PyBytes_FromObject(data)
    
    input_data = PyBytes_AS_STRING(data)
    input_size = PyBytes_GET_SIZE(data)
    
    # Check if data already exists in fingerprint dictionary
    if ctx.enable_incremental:
        existing_data = msgpack_fingerprint_dict_lookup(&ctx.fingerprint_dict, input_data, input_size, &data_hash)
        if existing_data != NULL:
            # Data already exists, return reference (TODO: implement reference encoding)
            Py_DECREF(existing_data)
            # For now, just return the data as-is
            output_data = <char*>malloc(input_size)
            if output_data == NULL:
                raise MemoryError("Unable to allocate output buffer")
            memcpy(output_data, input_data, input_size)
            output_size = input_size
            
            # Create extension header
            memset(&header, 0, sizeof(header))
            header.version = MSGPACK_STREAM_VERSION
            header.flags = MSGPACK_EXT_FLAG_INCREMENTAL
            header.timestamp = <uint32_t>time(NULL)
            header.original_size = <uint32_t>input_size
            
            # Create final output with header
            cdef char* final_output = <char*>malloc(sizeof(header) + output_size)
            if final_output == NULL:
                free(output_data)
                raise MemoryError("Unable to allocate final output buffer")
            memcpy(final_output, &header, sizeof(header))
            memcpy(final_output + sizeof(header), output_data, output_size)
            
            free(output_data)
            
            # Create Python bytes object and return it
            cdef PyObject* result = PyBytes_FromStringAndSize(final_output, sizeof(header) + output_size)
            free(final_output)
            return result
    
    # Compress data
    if ctx.enable_compression:
        if msgpack_compression_compress(&ctx.compression_ctx, input_data, input_size, &compressed_data, &compressed_size) != MSGPACK_STREAM_OK:
            raise RuntimeError("Compression failed")
    else:
        # No compression, just copy data
        compressed_data = <char*>malloc(input_size)
        if compressed_data == NULL:
            raise MemoryError("Unable to allocate compressed buffer")
        memcpy(compressed_data, input_data, input_size)
        compressed_size = input_size
    
    # Encrypt data
    if ctx.enable_encryption:
        if msgpack_encryption_encrypt(&ctx.encryption_ctx, compressed_data, compressed_size, &encrypted_data, &encrypted_size) != MSGPACK_STREAM_OK:
            free(compressed_data)
            raise RuntimeError("Encryption failed")
        free(compressed_data)
    else:
        # No encryption, use compressed data directly
        encrypted_data = compressed_data
        encrypted_size = compressed_size
    
    # Create extension header
    memset(&header, 0, sizeof(header))
    header.version = MSGPACK_STREAM_VERSION
    header.flags = 0
    
    if ctx.enable_compression:
        header.flags |= MSGPACK_EXT_FLAG_COMPRESSED
    if ctx.enable_encryption:
        header.flags |= MSGPACK_EXT_FLAG_ENCRYPTED
    if ctx.enable_incremental:
        header.flags |= MSGPACK_EXT_FLAG_INCREMENTAL
    
    header.compression = ctx.compression_ctx.algo
    header.compression_level = ctx.compression_ctx.level
    header.encryption = ctx.encryption_ctx.algo
    header.timestamp = <uint32_t>time(NULL)
    memset(header.mac, 0, sizeof(header.mac))  # TODO: Generate actual MAC
    header.original_size = <uint32_t>input_size
    header.compressed_size = <uint32_t>compressed_size
    
    # Create final output with header
    output_size = sizeof(header) + encrypted_size
    output_data = <char*>malloc(output_size)
    if output_data == NULL:
        if ctx.enable_encryption:
            free(encrypted_data)
        raise MemoryError("Unable to allocate output buffer")
    
    memcpy(output_data, &header, sizeof(header))
    memcpy(output_data + sizeof(header), encrypted_data, encrypted_size)
    
    if ctx.enable_encryption:
        free(encrypted_data)
    
    # Add to fingerprint dictionary if incremental is enabled
    if ctx.enable_incremental:
        if data_hash == 0:
            data_hash = msgpack_stream_hash(input_data, input_size)
        Py_INCREF(data)
        msgpack_fingerprint_dict_add(&ctx.fingerprint_dict, input_data, input_size, data, data_hash)
    
    # Create Python bytes object and return it
    cdef PyObject* result = PyBytes_FromStringAndSize(output_data, output_size)
    free(output_data)
    
    return result


def _unpack_stream_extensions(object ctx_obj, object data):
    """Unpack data with streaming extensions"""
    cdef msgpack_stream_extensions_context_t* ctx = <msgpack_stream_extensions_context_t*>ctx_obj
    cdef const char* input_data = PyBytes_AS_STRING(data)
    cdef size_t input_size = PyBytes_GET_SIZE(data)
    cdef msgpack_extension_header_t header
    cdef char* decrypted_data = NULL
    cdef size_t decrypted_size = 0
    cdef char* decompressed_data = NULL
    cdef size_t decompressed_size = 0
    
    # Check if input is large enough to contain the header
    if input_size < sizeof(header):
        raise ValueError("Incomplete input data")
    
    # Parse extension header
    memcpy(&header, input_data, sizeof(header))
    
    # Decrypt data if needed
    if header.flags & MSGPACK_EXT_FLAG_ENCRYPTED:
        if msgpack_encryption_decrypt(&ctx.encryption_ctx, input_data + sizeof(header), input_size - sizeof(header), &decrypted_data, &decrypted_size) != MSGPACK_STREAM_OK:
            raise RuntimeError("Decryption failed")
    else:
        # No encryption, use data directly
        decrypted_data = <char*>malloc(input_size - sizeof(header))
        if decrypted_data == NULL:
            raise MemoryError("Unable to allocate decrypted buffer")
        memcpy(decrypted_data, input_data + sizeof(header), input_size - sizeof(header))
        decrypted_size = input_size - sizeof(header)
    
    # Decompress data if needed
    if header.flags & MSGPACK_EXT_FLAG_COMPRESSED:
        if msgpack_compression_decompress(&ctx.compression_ctx, decrypted_data, decrypted_size, &decompressed_data, &decompressed_size) != MSGPACK_STREAM_OK:
            if header.flags & MSGPACK_EXT_FLAG_ENCRYPTED:
                free(decrypted_data)
            raise RuntimeError("Decompression failed")
    else:
        # No compression, use decrypted data directly
        decompressed_data = decrypted_data
        decompressed_size = decrypted_size
    
    # Create Python bytes object
    cdef PyObject* result = PyBytes_FromStringAndSize(decompressed_data, decompressed_size)
    
    # Free buffers
    free(decompressed_data)
    if not (header.flags & MSGPACK_EXT_FLAG_COMPRESSED) and (header.flags & MSGPACK_EXT_FLAG_ENCRYPTED):
        free(decrypted_data)
    
    return result

# Export functions to Python
__all__ = [
    '_create_stream_extensions_context',
    '_destroy_stream_extensions_context',
    '_pack_stream_extensions',
    '_unpack_stream_extensions'
]