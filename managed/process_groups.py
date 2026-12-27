"""Run and signal separate worker process groups."""
import os
import signal
import subprocess


def signal_group(pgid, sig):
    if pgid <= 1 or pgid == os.getpgrp():
        raise ValueError('Refusing to signal unsafe process group')
    os.killpg(pgid, sig)


def run_group(args, *, timeout, check=False, **kwargs):
    """Stop helpers as well as the direct child before returning a timeout."""
    with subprocess.Popen(args, start_new_session=True, **kwargs) as process:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except BaseException:
            # subprocess.run kills only the direct child. A Git HTTP helper
            # must not outlive its fetch or keep an uncertain push running.
            try:
                signal_group(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise  # Popen's context manager reaps the direct child.
        result = subprocess.CompletedProcess(args, process.returncode, stdout, stderr)
        if check:
            result.check_returncode()
        return result
