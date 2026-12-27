"""Run and signal separate worker process groups."""
import os
import signal
import subprocess
import time


TERMINATION_GRACE_SECONDS = 2


def signal_group(pgid, sig):
    if pgid <= 1 or pgid == os.getpgrp():
        raise ValueError('Refusing to signal unsafe process group')
    os.killpg(pgid, sig)


def _stop_group(process):
    # Let Git release index.lock and ref locks. A transport may survive its
    # leader, so poll the group even after the direct child has been reaped.
    def send(sig):
        try:
            signal_group(process.pid, sig)
        except PermissionError:
            # macOS can report EPERM for a dying group even after delivering
            # the signal. Only ESRCH means the group has disappeared.
            pass

    try:
        send(signal.SIGTERM)
        deadline = time.monotonic() + TERMINATION_GRACE_SECONDS
        while True:
            process.poll()
            send(0)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(0.05, remaining))
        send(signal.SIGKILL)
    except ProcessLookupError:
        pass  # The group is gone.


def run_group(args, *, timeout=None, check=False, capture_output=False, input=None, **kwargs):
    """Stop helpers as well as the direct child before returning a timeout."""
    if input is not None:
        if kwargs.get('stdin') is not None:
            raise ValueError('stdin and input arguments may not both be used')
        kwargs['stdin'] = subprocess.PIPE
    if capture_output:
        if kwargs.get('stdout') is not None or kwargs.get('stderr') is not None:
            raise ValueError('stdout and stderr arguments may not be used with capture_output')
        kwargs['stdout'] = kwargs['stderr'] = subprocess.PIPE
    with subprocess.Popen(args, start_new_session=True, **kwargs) as process:
        try:
            stdout, stderr = process.communicate(input=input, timeout=timeout)
        except BaseException:
            # subprocess.run kills only the direct child. A Git HTTP helper
            # must not outlive its fetch or keep an uncertain push running.
            _stop_group(process)
            raise  # Popen's context manager reaps the direct child.
        result = subprocess.CompletedProcess(args, process.returncode, stdout, stderr)
        if check:
            result.check_returncode()
        return result
