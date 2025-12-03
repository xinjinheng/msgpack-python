"""
Checkpoint module for msgpack
"""
import zlib
import fcntl
import pickle
from typing import Optional, Tuple, Dict, Any

from .exceptions import FormatError


def patch_unpacker(unpacker_class):
    original_init = unpacker_class.__init__
    original_unpack = unpacker_class.unpack
    original_next = None

    if hasattr(unpacker_class, '__next__'):
        original_next = unpacker_class.__next__

    class CheckpointManager:
        VERSION = '1.0.0'

        def __init__(self, unpacker):
            self.unpacker = unpacker
            self._checksum = 0

        def _calculate_checksum(self, data: bytes) -> int:
            """Calculate CRC32 checksum for data integrity"""
            return zlib.crc32(data)

        def _get_stack_state(self) -> dict:
            """Get current stack state from Unpacker"""
            if hasattr(self.unpacker, 'ctx') and hasattr(self.unpacker.ctx, 'stack'):
                ctx = self.unpacker.ctx
                stack = ctx.stack
                return {
                    'cs': ctx.cs,
                    'trail': ctx.trail,
                    'top': ctx.top,
                    'stack': [{
                        'size': stack[i].size,
                        'count': stack[i].count,
                        'ct': stack[i].ct,
                        'obj': stack[i].obj
                    } for i in range(ctx.top)]
                }
            else:
                return {}

        def _set_stack_state(self, state: dict):
            """Set stack state in Unpacker"""
            if hasattr(self.unpacker, 'ctx'):
                ctx = self.unpacker.ctx
                stack = ctx.stack

                ctx.cs = state['cs']
                ctx.trail = state['trail']
                ctx.top = state['top']

                for i, item in enumerate(state['stack']):
                    if i < ctx.top:
                        stack[i].size = item['size']
                        stack[i].count = item['count']
                        stack[i].ct = item['ct']
                        stack[i].obj = item['obj']

        def save_checkpoint(self, file_path: str):
            """Save Unpacker state to checkpoint file"""
            # Save configuration parameters
            config = {
                'encoding': getattr(self.unpacker, 'encoding', None),
                'use_list': getattr(self.unpacker, 'use_list', True),
                'object_hook': getattr(self.unpacker, 'object_hook', None),
                'list_hook': getattr(self.unpacker, 'list_hook', None),
                'object_pairs_hook': getattr(self.unpacker, 'object_pairs_hook', None),
                'raw': getattr(self.unpacker, 'raw', False),
                'strict_map_key': getattr(self.unpacker, 'strict_map_key', False),
                'max_buffer_size': getattr(self.unpacker, 'max_buffer_size', None),
            }

            # Handle buffer state
            buffer_content = b''
            buffer_head = 0
            buffer_tail = 0

            if hasattr(self.unpacker, 'buf') and hasattr(self.unpacker, 'buf_head') and hasattr(self.unpacker, 'buf_tail'):
                buffer_head = self.unpacker.buf_head
                buffer_tail = self.unpacker.buf_tail
                buffer_content = self.unpacker.buf[buffer_head:buffer_tail]
            elif hasattr(self.unpacker, '_buffer') and hasattr(self.unpacker, '_buff_i'):
                buffer_head = self.unpacker._buff_i
                buffer_tail = len(self.unpacker._buffer)
                buffer_content = self.unpacker._buffer[buffer_head:buffer_tail]
                # Check if _buf_checkpoint exists and use it to optimize buffer saving
                if hasattr(self.unpacker, '_buf_checkpoint'):
                    buffer_head -= self.unpacker._buf_checkpoint
                    buffer_content = buffer_content[self.unpacker._buf_checkpoint:]

            stack_state = self._get_stack_state()

            checkpoint_data = {
                'version': self.VERSION,
                'config': config,
                'buffer_content': buffer_content,
                'buffer_head': buffer_head,
                'buffer_tail': buffer_tail,
                'stack_state': stack_state,
                'parsed_objects': self.unpacker._parsed_objects,
                'checksum': self._calculate_checksum(buffer_content),
                'total_buffer_size': len(buffer_content) if buffer_content else 0
            }

            # Use atomic file write to prevent corrupted checkpoints
            temp_file = f"{file_path}.tmp"
            with open(temp_file, 'wb') as f:
                # Write with atomic operation on POSIX systems
                pickle.dump(checkpoint_data, f)
            import os
            os.replace(temp_file, file_path)

        def load_checkpoint(self, file_path: str) -> dict:
            """Load checkpoint from file and restore state"""
            with open(file_path, 'rb') as f:
                checkpoint_data = pickle.load(f)

            # Version compatibility check
            if not self._is_version_compatible(checkpoint_data['version']):
                raise ValueError(f"Checkpoint version incompatible. Expected {self.VERSION}, got {checkpoint_data['version']}")

            # Data integrity check
            calculated_checksum = self._calculate_checksum(checkpoint_data['buffer_content'])
            if calculated_checksum != checkpoint_data['checksum']:
                raise ValueError("Checkpoint data integrity check failed")

            # Restore progress counter
            self.unpacker._parsed_objects = checkpoint_data['parsed_objects']

            # Restore buffer state
            if hasattr(self.unpacker, '_buffer') and hasattr(self.unpacker, '_buff_i'):
                self.unpacker._buffer = checkpoint_data['buffer_content']
                self.unpacker._buff_i = checkpoint_data['buffer_head']
                if hasattr(self.unpacker, '_buf_checkpoint'):
                    self.unpacker._buf_checkpoint = 0
            elif hasattr(self.unpacker, 'buf') and hasattr(self.unpacker, 'buf_head') and hasattr(self.unpacker, 'buf_tail'):
                self.unpacker.buf = checkpoint_data['buffer_content']
                self.unpacker.buf_head = 0
                self.unpacker.buf_tail = len(checkpoint_data['buffer_content'])

            # Restore stack state
            if checkpoint_data['stack_state']:
                self._set_stack_state(checkpoint_data['stack_state'])

            return checkpoint_data

        def _is_version_compatible(self, version: str) -> bool:
            """Check if checkpoint version is compatible"""
            try:
                current_major = int(self.VERSION.split('.')[0])
                checkpoint_major = int(version.split('.')[0])

                return current_major == checkpoint_major
            except (AttributeError, ValueError, IndexError):
                return False

        def _get_total_estimated_objects(self) -> Optional[int]:
            """
            Estimate total number of objects to be unpacked.
            
            This is a heuristic based on buffer size and average object size.
            Returns None if estimation is not possible.
            """
            buffer_size = 0
            if hasattr(self.unpacker, '_buffer'):
                buffer_size = len(self.unpacker._buffer)
            elif hasattr(self.unpacker, 'buf'):
                buffer_size = len(self.unpacker.buf)
            
            if buffer_size == 0:
                return None
            
            # Use average object size heuristic
            # This is a simple heuristic - 100 bytes per object on average
            average_object_size = 100
            estimated_objects = buffer_size // average_object_size
            
            # Add currently parsed objects
            total_estimated = estimated_objects + self.unpacker._parsed_objects
            
            return max(total_estimated, self.unpacker._parsed_objects + 1)

    class PatchedUnpacker(unpacker_class):
        def __init__(self, *args, **kwargs):
            original_init(self, *args, **kwargs)
            self._parsed_objects = 0
            self._checkpoint_manager = CheckpointManager(self)

        def save_checkpoint(self, file_path: str):
            self._checkpoint_manager.save_checkpoint(file_path)

        def load_checkpoint(self, file_path: str) -> dict:
            return self._checkpoint_manager.load_checkpoint(file_path)

        def get_progress(self) -> Tuple[int, Optional[int]]:
            """
            Get unpacking progress.
            
            Returns:
                Tuple[int, Optional[int]]: (parsed_objects, total_estimated_objects)
                total_estimated_objects is None if total buffer size is unknown
            """
            total_objects = None
            if hasattr(self._checkpoint_manager, '_get_total_estimated_objects'):
                total_objects = self._checkpoint_manager._get_total_estimated_objects()
            return (self._parsed_objects, total_objects)

        def reset_progress(self):
            """Reset progress counter"""
            self._parsed_objects = 0

        def get_statistics(self) -> Dict[str, Any]:
            """Get detailed unpacking statistics"""
            buffer_size = 0
            if hasattr(self, '_buffer'):
                buffer_size = len(self._buffer)
            elif hasattr(self, 'buf'):
                buffer_size = len(self.buf)
            
            return {
                'parsed_objects': self._parsed_objects,
                'remaining_buffer_size': buffer_size,
                'has_checkpoint': hasattr(self, '_checkpoint_manager'),
            }

        def _update_progress(self):
            self._parsed_objects += 1

        def unpack(self, *args, **kwargs):
            result = original_unpack(self, *args, **kwargs)
            self._update_progress()
            return result

        if original_next:
            def __next__(self):
                result = original_next(self)
                self._update_progress()
                return result

        def feed(self, data: bytes):
            """Feed data to the unpacker"""
            result = super().feed(data)
            return result

        def feed_eof(self):
            """Indicate end of input"""
            result = super().feed_eof()
            return result

        def read_bytes(self, n: int = -1) -> bytes:
            """Read bytes from the unpacker"""
            result = super().read_bytes(n)
            return result

    PatchedUnpacker.__name__ = unpacker_class.__name__
    PatchedUnpacker.__doc__ = unpacker_class.__doc__

    return PatchedUnpacker