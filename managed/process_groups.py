"""Signal only a separate worker process group."""
import os


def signal_group(pgid, sig):
    if pgid <= 1 or pgid == os.getpgrp():
        raise ValueError('Refusing to signal unsafe process group')
    os.killpg(pgid, sig)
