#!/usr/bin/env python3
"""Run a command fully detached: its own session, output to a file.

    python3 detach.py <logfile> <command> [args...]

Why this exists. `nohup cmd > log 2>&1 &` makes a command ignore SIGHUP, but it
stays in the launching shell's **process group** -- so anything that signals that
group (`kill -- -PGID`, or a tool harness reaping the children of a command that
has finished) takes it down anyway. On 2026-10-23 a Cruise Control started that way
logged a clean "Shutting down Cruise Control..." fourteen minutes later with nobody
having asked it to, which is indistinguishable from a crash until you read the log
and find an orderly shutdown and no hs_err file.

A double fork with setsid() in between puts the process in a session of its own,
with no controlling terminal and no shared process group, so only a signal aimed at
its own pid can stop it. Returns as soon as the first child is forked, so a caller
does not need `&`.
"""
import os
import sys

if len(sys.argv) < 3:
    sys.exit(__doc__)
log, cmd = sys.argv[1], sys.argv[2:]

if os.fork():
    os._exit(0)          # the caller returns here
os.setsid()              # new session: no controlling tty, new process group
if os.fork():
    os._exit(0)          # cannot reacquire a terminal

fd = os.open(log, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
os.dup2(fd, 1)
os.dup2(fd, 2)
os.dup2(os.open(os.devnull, os.O_RDONLY), 0)
os.execvp(cmd[0], cmd)
