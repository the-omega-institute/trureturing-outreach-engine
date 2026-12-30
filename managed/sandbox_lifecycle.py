"""Wire adapter for Rust lifecycle health and replacement recovery decisions."""
import json
import subprocess
from .note_chain import call_native


def native(operation, **values):
    return call_native({'schema': 'outreach.sandbox-lifecycle.v1',
                        'operation': operation, **values},
                       program='outreach-creation-recovery', timeout=5)


def policy_config(config):
    policy = {key: config[key] for key in ('revive_stall_seconds', 'health_call_seconds')
              if key in config}
    if policy:
        try:
            native('validate', config=policy)
        except subprocess.CalledProcessError as error:
            raise ValueError('Invalid sandbox_pool lifecycle setting: ' + ', '.join(policy)) from error
    return policy


def rearm_candidate(cleanup, agent):
    """Skip native process startup for obviously ineligible ledger rows."""
    check = cleanup.get('operator_check') or {}
    if check.get('kind') == 'cma-sandbox-cleanup':
        # Only the routing check can resume a wait (sandbox_lifecycle/cleanup.rs).
        if check.get('reason') != 'Sandbox GET returned an unclassified 404; verify CMA routing/resource shape':
            return False
        return bool(native('retire-rearm', cleanup=cleanup, agent=agent))
    errors = cleanup.get('errors')
    if not errors or any(cleanup.get(k) for k in (
            'not_ready_rearmed', 'not_ready_retries', 'stop_outcome', 'delete_outcome',
            'cleanup_error', 'sandbox_delete_error', 'observation_error', 'transport_error',
            'stop_transport_error', 'delete_transport_error', 'sandbox_transport_error')):
        return False
    for error in errors:
        if (not isinstance(error, dict) or error.get('status') != 409 or
                error.get('action') not in ('stop', 'delete')):
            return False
        if 'agent_not_ready' in error:
            if not error['agent_not_ready']:
                return False
            continue
        body = error.get('error')
        if isinstance(body, str):
            try:
                body = json.loads(body)
            except ValueError:
                pass
        if isinstance(body, dict):
            nested = body.get('error')
            code = body.get('code', nested.get('code') if isinstance(nested, dict) else None)
            if isinstance(code, str) and code != 'agent_not_ready':
                return False
        if 'agent_not_ready' not in str(body):
            return False
    return bool(native('retire-rearm', cleanup=cleanup, agent=agent))


def probe(cma, cleanup, data, owned, now):
    from .cma import CMA

    def read(path, gone):
        try:
            return cma.request(path)
        except Exception as exc:
            return gone if CMA._gone(exc) else {}

    view = read('/api/v1/agents/' + data['agent_id'], {'status': 'deleted'})
    sandbox = None
    if view.get('status') in ('stopped', 'failed', 'terminal', 'completed', 'cancelled', 'canceled'):
        sid = (owned or (view.get('sandbox') or {}).get('id') or
               data.get('pool_sandbox_id') or data.get('sandbox_id'))
        if sid:
            sandbox = read('/api/v1/sandboxes/' + sid, {'status': 'gone', 'id': sid})
    return native('retire-probe', cleanup=cleanup, agent=data['agent_id'],
                  view=view, sandbox=sandbox, now=now)


def observe(entry, sandbox, now, config):
    # Legacy observations without lifecycle data need no native policy call.
    if not sandbox.get('lifecycle') and not entry.get('lifecycle_stall'):
        return entry
    return native('observe', entry=entry, sandbox=sandbox, now=now, config=config)


def quota_waiting(row):
    if row['data'].get('recovery',{}).get('kind')!='sandbox-replacement-quota':return False
    return native('quota-waiting',task=row)
