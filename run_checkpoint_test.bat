@echo off
set MSGPACK_PUREPYTHON=1
echo Running checkpoint test with pure Python mode enabled...
python -u test_checkpoint_complete.py
pause