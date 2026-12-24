#!/usr/bin/env python3
"""Run a command with its own scratch folder, and remove the folder afterwards.

Many tests make temporary folders and never remove them. Run through this, every folder
made with the `tempfile` functions is inside one folder, which is removed when the command
ends, however it ends: it passes, fails, or is interrupted. Only `TMPDIR` changes in the
command's environment. Its exit status is returned unchanged, except that a command stopped by a
signal gives the shell's status, 128 plus the signal, and an interrupted run does too.

    python scripts/scratch_run.py -- <command> [args...]
"""
import os
import shutil
import signal
import subprocess
import sys
import tempfile


GRACE_SECONDS = 15


class _Stopped(Exception):
    def __init__(self, signum):
        super().__init__(signum)
        self.signum = signum


def _stop(signum, _frame):
    raise _Stopped(signum)


def run_in_scratch(command, *, env=None, cwd=None):
    """The command's exit status; its scratch folder is gone when this returns."""
    previous = {}
    scratch = None
    process = None
    try:
        # handlers first, so a stop signal that arrives while the folder is made still cleans up
        previous = {
            sig: signal.signal(sig, _stop) for sig in (signal.SIGTERM, signal.SIGHUP)
        }
        scratch = tempfile.mkdtemp(prefix="scratch-run-")
        child_env = {**(os.environ if env is None else env), "TMPDIR": scratch}
        try:
            process = subprocess.Popen(command, cwd=cwd, env=child_env)
            status = process.wait()
        except FileNotFoundError:
            return 127
        except (KeyboardInterrupt, _Stopped) as stop:
            signum = stop.signum if isinstance(stop, _Stopped) else signal.SIGINT
            _end(process, signum)
            return 128 + signum
        return 128 - status if status < 0 else status
    except (KeyboardInterrupt, _Stopped) as stop:
        signum = stop.signum if isinstance(stop, _Stopped) else signal.SIGINT
        _end(process, signum)
        return 128 + signum
    finally:
        if scratch is not None:
            shutil.rmtree(scratch, ignore_errors=True)
        for sig, handler in previous.items():
            # a handler set outside Python reads back as None and cannot be put back
            signal.signal(sig, signal.SIG_DFL if handler is None else handler)


def _end(process, signum):
    """Stop the command: pass the signal on, and kill it if it does not end in time or if
    another stop signal arrives while waiting."""
    if process is None:
        return
    try:
        process.send_signal(signum)
        process.wait(timeout=GRACE_SECONDS)
    except (subprocess.TimeoutExpired, KeyboardInterrupt, _Stopped):
        process.kill()
        process.wait()


def main(argv):
    if "--" not in argv or argv.index("--") == len(argv) - 1:
        print("usage: scratch_run.py -- <command> [args...]", file=sys.stderr)
        return 2
    return run_in_scratch(argv[argv.index("--") + 1 :])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
