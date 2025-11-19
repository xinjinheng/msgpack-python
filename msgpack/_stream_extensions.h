/*
 * MessagePack for Python streaming extensions
 *
 * Copyright (C) 2024 MessagePack Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef MSGPACK_STREAM_EXTENSIONS_H
#define MSGPACK_STREAM_EXTENSIONS_H

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>
#include <string.h>
#include <stdint.h>

#include "Python.h"
#include "sysdep.h"

/* Error codes */
#define MSGPACK_STREAM_OK 0
#define MSGPACK_STREAM_ERROR -1
#define MSGPACK_STREAM_NOT_SUPPORTED -2
#define MSGPACK_STREAM_INVALID_PARAM -3

/* Constants */
#define MSGPACK_STREAM_VERSION 1
#define MSGPACK_STREAM_MAX_COMPRESSION_LEVEL 9
#define MSGPACK_STREAM_MIN_COMPRESSION_LEVEL 1
#define MSGPACK_STREAM_DEFAULT_COMPRESSION_LEVEL 5

/* Compression algorithms */
typedef enum {
    MSGPACK_COMPRESSION_NONE = 0,
    MSGPACK_COMPRESSION_LZ77 = 1,
    MSGPACK_COMPRESSION_LZ4 = 2,  /* Placeholder for future expansion */
    MSGPACK_COMPRESSION_ZSTD = 3   /* Placeholder for future expansion */
} msgpack_compression_algorithm_t;

/* Encryption algorithms */
typedef enum {
    MSGPACK_ENCRYPTION_NONE = 0,
    MSGPACK_ENCRYPTION_AES_GCM = 1,
    MSGPACK_ENCRYPTION_CHACHA20_POLY1305 = 2
} msgpack_encryption_algorithm_t;

/* Extension header flags */
#define MSGPACK_EXT_FLAG_COMPRESSED (1 << 0)
#define MSGPACK_EXT_FLAG_ENCRYPTED (1 << 1)
#define MSGPACK_EXT_FLAG_INCREMENTAL (1 << 2)
#define MSGPACK_EXT_FLAG_VERSIONED (1 << 3)

/* Extension header */
typedef struct {
    uint8_t version;          /* Extension format version */
    uint8_t flags;            /* Flags (compressed, encrypted, etc.) */
    uint8_t compression;      /* Compression algorithm */
    uint8_t compression_level;/* Compression level (1-9) */
    uint8_t encryption;       /* Encryption algorithm */
    uint32_t timestamp;       /* Timestamp (seconds since epoch) */
    uint8_t mac[16];          /* Message authentication code (for encryption) */
    uint32_t original_size;   /* Original data size (for compression) */
    uint32_t compressed_size; /* Compressed data size (for compression) */
} msgpack_extension_header_t;

/* Data fingerprint */
typedef struct {
    uint64_t hash;            /* 64-bit hash of the data */
    uint32_t size;            /* Size of the data */
    PyObject* data;           /* Python object representing the data */
    struct msgpack_data_fingerprint* next;
} msgpack_data_fingerprint_t;

/* Bloom filter for fast duplicate detection */
typedef struct {
    uint64_t* bitset;
    size_t bitset_size;
    size_t hash_count;
} msgpack_bloom_filter_t;

/* Fingerprint dictionary */
typedef struct {
    msgpack_bloom_filter_t bloom_filter;
    msgpack_data_fingerprint_t* hash_table[256];  /* Simple hash table with 256 buckets */
    size_t size;
    size_t max_size;
} msgpack_fingerprint_dict_t;

/* Compression context */
typedef struct {
    msgpack_compression_algorithm_t algo;
    int level;
    void* internal;  /* Algorithm-specific context */
} msgpack_compression_context_t;

/* Encryption context */
typedef struct {
    msgpack_encryption_algorithm_t algo;
    uint8_t key[32];  /* 256-bit key */
    uint8_t nonce[16]; /* 128-bit nonce (for GCM/ChaCha20-Poly1305) */
    void* internal;  /* Algorithm-specific context */
} msgpack_encryption_context_t;

/* Streaming extensions context */
typedef struct {
    msgpack_fingerprint_dict_t fingerprint_dict;
    msgpack_compression_context_t compression_ctx;
    msgpack_encryption_context_t encryption_ctx;
    bint enable_incremental;
    bint enable_compression;
    bint enable_encryption;
    PyObject* sensitive_fields;  /* List of sensitive field paths */
} msgpack_stream_extensions_context_t;

/* Function declarations */

/* Bloom filter operations */
int msgpack_bloom_filter_init(msgpack_bloom_filter_t* filter, size_t estimated_size, double false_positive_rate);
void msgpack_bloom_filter_destroy(msgpack_bloom_filter_t* filter);
int msgpack_bloom_filter_add(msgpack_bloom_filter_t* filter, uint64_t hash);
bool msgpack_bloom_filter_contains(msgpack_bloom_filter_t* filter, uint64_t hash);

/* Fingerprint dictionary operations */
int msgpack_fingerprint_dict_init(msgpack_fingerprint_dict_t* dict, size_t max_size);
void msgpack_fingerprint_dict_destroy(msgpack_fingerprint_dict_t* dict);
PyObject* msgpack_fingerprint_dict_lookup(msgpack_fingerprint_dict_t* dict, const char* data, size_t size, uint64_t* hash_out);
int msgpack_fingerprint_dict_add(msgpack_fingerprint_dict_t* dict, const char* data, size_t size, PyObject* obj, uint64_t hash);
void msgpack_fingerprint_dict_clear(msgpack_fingerprint_dict_t* dict);

/* Compression operations */
int msgpack_compression_init(msgpack_compression_context_t* ctx, msgpack_compression_algorithm_t algo, int level);
int msgpack_compression_compress(msgpack_compression_context_t* ctx, const char* input, size_t input_size, char** output, size_t* output_size);
int msgpack_compression_decompress(msgpack_compression_context_t* ctx, const char* input, size_t input_size, char** output, size_t* output_size);
void msgpack_compression_destroy(msgpack_compression_context_t* ctx);

/* Encryption operations */
int msgpack_encryption_init(msgpack_encryption_context_t* ctx, msgpack_encryption_algorithm_t algo, const uint8_t* key, size_t key_size, const uint8_t* nonce, size_t nonce_size);
int msgpack_encryption_encrypt(msgpack_encryption_context_t* ctx, const char* input, size_t input_size, char** output, size_t* output_size);
int msgpack_encryption_decrypt(msgpack_encryption_context_t* ctx, const char* input, size_t input_size, char** output, size_t* output_size);
void msgpack_encryption_destroy(msgpack_encryption_context_t* ctx);

/* Streaming extensions context operations */
int msgpack_stream_extensions_init(msgpack_stream_extensions_context_t* ctx, PyObject* kwargs);
void msgpack_stream_extensions_destroy(msgpack_stream_extensions_context_t* ctx);
int msgpack_stream_extensions_pack(msgpack_stream_extensions_context_t* ctx, const char* input, size_t input_size, char** output, size_t* output_size);
int msgpack_stream_extensions_unpack(msgpack_stream_extensions_context_t* ctx, const char* input, size_t input_size, char** output, size_t* output_size);

/* Utility functions */
uint64_t msgpack_stream_hash(const char* data, size_t size);
int msgpack_stream_generate_nonce(uint8_t* nonce, size_t size);

#endif /* MSGPACK_STREAM_EXTENSIONS_H */