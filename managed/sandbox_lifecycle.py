"""Wire adapter for Rust lifecycle health and replacement recovery decisions."""
from .note_chain import call_native


def native(operation, **values):
    return call_native({'schema': 'outreach.sandbox-lifecycle.v1',
                        'operation': operation, **values},
                       program='outreach-creation-recovery', timeout=5)


def observe(entry, sandbox, now, config):
    # Legacy observations without lifecycle data need no native policy call.
    if not sandbox.get('lifecycle') and not entry.get('lifecycle_stall'):
        return entry
    return native('observe', entry=entry, sandbox=sandbox, now=now, config=config)


def quota_waiting(row):
    if row['data'].get('recovery',{}).get('kind')!='sandbox-replacement-quota':return False
    return native('quota-waiting',task=row)
