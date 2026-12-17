"""Synthetic reviewed-note chains shared by claim and advance parity cases."""
import base64
import copy
from pathlib import Path
import tempfile

import runner
from managed.pipeline import source_identity
from managed.queue import canonical, digest
from managed.tasks import Tasks


def candidates():
    for name in ('global', 'global-saved', 'free-group', 'free-group-saved',
                 'priority-lanes', 'followup', 'blocked-downstream', 'local-kinds-saved',
                 'local-kinds-two-groups'):
        local = name.startswith('local-kinds-')
        config=dict(paused=False,kinds={kind:True for kind in
                    ('shortnote','mathesis','firstcontact','reply','research')},
                    max_active=2,agent_template={},followup_lane=name=='followup')
        pooled=name not in {'global','global-saved'}
        if pooled:
            config.update(advance={},sandbox_pool=dict(max_sandboxes=2,agents_per_sandbox=10,
                prioritize_correspondence_notes=local or name in {'priority-lanes','followup'},
                groups=[dict(name='notes',kinds=['shortnote','mathesis','firstcontact'],max_sandboxes=1),
                        dict(name='mail',kinds=['reply','research'],max_sandboxes=1)]))
        if local:
            pool=config['sandbox_pool']
            pool['local_kinds']=pool['groups'].pop(0)['kinds']
            if name=='local-kinds-two-groups':
                pool['groups'][0]['kinds']=['reply']
                pool['groups'].append(dict(name='science',kinds=['research'],max_sandboxes=1))
        if local or name=='free-group':config['kind_quota']='equal'
        upstream=dict(id='synthetic-result',upstream_status='resolved-at-current-snapshot',
                      upstream=dict(repository='fixture/proofs',resolution_kind='proved',
                                    declaration_gids=['Synthetic.theorem']))
        origin=dict(result_id=upstream['id'],source_identity=source_identity(upstream))
        note_result=dict(schema_version=1,task_id='reviewed-note',outcome='completed',
                         report='Checked synthetic result.',artifacts=[],packet=None)
        with tempfile.TemporaryDirectory() as directory:
            tasks=Tasks(Path(directory)/'state.sqlite3',clock=lambda:runner.NOW)
            def add(task,kind='shortnote',inputs=None):
                return tasks.add(dict(schema_version=1,id=task,kind=kind,owner='owner-'+task,
                    inputs=inputs or {},source_revision='a'*40,workflow_hash='b'*64))
            reviewed=add('reviewed-note',inputs={'pipeline':dict(origin,scenario=3)})
            tasks.update(reviewed['id'],reviewed['revision'],'verified',
                         dict(result=note_result,review={'verdict':'PASS'}))
            parent=add('revision-parent')
            tasks.update(parent['id'],parent['revision'],'revising',
                         dict(result=note_result,continuation_id='revision'))
            add('new-note')
            add('revision',inputs={'automation_parent':dict(task_id=parent['id'],
                result_hash=digest(note_result),purpose='revision')})
            if name=='followup':
                add('followup-note',inputs={'owner_ids':['followup-scholar']})
                add('followup-mathesis','mathesis',{'owner_ids':['another-scholar']})
            child=dict(origin,note_task_id=reviewed['id'],note_result_hash=digest(note_result))
            add('contact','firstcontact',dict(pipeline=dict(child,scenario=2),
                                            recipient_emails=['author@example.invalid']))
            add('mathesis','mathesis',{'pipeline':dict(child,scenario=4)})
            if local or name in {'priority-lanes','followup'}:
                add('reply','reply')
                add('triage','research',{'kind_tag':'triage'})
                add('correspondence',inputs={'reply_origin_task_id':'reply'})
                if name=='local-kinds-two-groups':
                    add('science-a','research')
                    add('science-b','research')
                config['max_active']=20
            entries=[dict(sandbox_id='sbx_'+group,workspace_id='ws_'+group,group=group,
                          state='active',agents_placed=0,idle_since=runner.NOW)
                     for group in (g['name'] for g in config['sandbox_pool']['groups'])] if pooled else []
            for key,value in [('sandbox_pool',entries),('sandbox_pool_cleanup',[]),('sandbox_pool_errors',[])]:
                tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',(key,canonical(value)))
            if name=='local-kinds-saved':
                block=dict(since=runner.NOW-60,last_probe_at=runner.NOW-10,probe_task='revision')
                tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',('credit_block',canonical(block)))
            initial=runner.dump(tasks);tasks.close()
        tables={'results':{'results':[upstream]},
                'contacts':{'contacts':[dict(id='author',name='Synthetic Author',email='author@example.invalid')]},
                'refusals':{'refusals':[]}}
        case=dict(schema_version=1,id='admission-chain-'+name,stage='admission',
                  source_test='test_admission.AdmissionTests.test_python_first_cases',
                  initial_rows=initial,initial_files={f'tables/{key}.json':
                    base64.b64encode(canonical(value).encode()).decode() for key,value in tables.items()},
                  script=[],adapter_attributes={},config=config,now=runner.NOW,
                  workflow='b'*64,revision='a'*40,pin_workflows={'a'*40:'b'*64},
                  claim_firstcontact=True)
        if pooled:case['pool_available']=[e['sandbox_id'] for e in entries]
        if name.endswith('saved'):
            case['previous_units']={'advance':['revision','new-note','mathesis','contact']}
        if name=='blocked-downstream':case['slot_blocked']=['contact','mathesis']
        yield case


def collection_cases():
    from test_collection import base
    for admission in candidates():
        case=base('chain-'+admission['id'].removeprefix('admission-chain-'),'advance')
        for key in ('initial_rows','initial_files','config','pool_available','previous_units'):
            if key in admission:case[key]=copy.deepcopy(admission[key])
        if admission.get('config', {}).get('sandbox_pool', {}).get('local_kinds'):
            # Queue rotation needs no installation identities or endpoints.
            case.pop('installation')
            case.update(workflow=admission['workflow'],
                        binding=dict(source_revision=admission['revision'], workflow_hash=admission['workflow']))
        case.update(task_id='reviewed-note',trace_order=True,tick_seconds=540,queue_order_only=True)
        yield case
