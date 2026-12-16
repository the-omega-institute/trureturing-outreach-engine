"""Keep scripted sleeps local to the module under test."""
import time
from types import SimpleNamespace
from unittest.mock import Mock, patch


def patch_sleep(target, sleep=None):
    # subprocess also uses time.sleep to reap children with a timeout.
    clock = SimpleNamespace(**{k: v for k, v in vars(time).items() if not k.startswith('_')})
    clock.sleep = Mock() if sleep is None else sleep
    return patch(target, clock)
