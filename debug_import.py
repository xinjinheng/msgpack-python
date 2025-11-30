#!/usr/bin/env python

import traceback

try:
    import msgpack.chunked
    print('Import successful!')
except Exception as e:
    print(f'Import failed: {e}')
    traceback.print_exc()