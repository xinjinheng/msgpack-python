#!/usr/bin/env python

import traceback
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

try:
    import msgpack.chunked
    print('Successfully imported msgpack.chunked!')
except Exception as e:
    print(f'Error importing msgpack.chunked: {type(e).__name__}: {e}')
    traceback.print_exc()