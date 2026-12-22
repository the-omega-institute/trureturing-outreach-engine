"""Python-first result collection, repair, retirement and acknowledgement cases.

Refresh only this slice: python3.12 scenarios/test_collection.py --extract
"""
import base64
from contextlib import ExitStack, redirect_stderr, redirect_stdout
import copy
import hashlib
import hmac
import io
import json
from pathlib import Path
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import runner
from collection import execute
from extract import Capture
from managed import control, location
from managed.queue import canonical, digest
from managed.tasks import Tasks

ROOT = Path(__file__).resolve().parents[1]
SOURCE = 'test_collection.CollectionTests.test_python_first_cases'


def result(task='collection-task', **kw):
    return dict(schema_version=1, task_id=task, outcome='completed', report='Checked synthetic result.', artifacts=[], packet=None, **kw)


def artifact(name='evidence.txt', raw=b'synthetic evidence', agent=True):
    return dict(release_tag='outreach-task-collection-task', name=name, role='evidence', bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest(), **({'agent_path':'deliverables/'+name} if agent else {}))


def base(name, operation='collect', state='running', data=None):
    request = dict(schema_version=1, id='collection-task', kind='research', owner='synthetic-owner', inputs={}, source_revision='a'*40, workflow_hash='e'*64)
    with tempfile.TemporaryDirectory() as directory:
        tasks=Tasks(Path(directory)/'state.sqlite3', clock=lambda:runner.NOW)
        row=tasks.add(request)
        tasks.update(row['id'], row['revision'], state, data if data is not None else dict(agent_id='agt_original', response_id='resp_original'))
        for key in ('sandbox_pool','sandbox_pool_cleanup','sandbox_pool_errors'):tasks.db.execute('INSERT INTO pipeline_state VALUES(?,?)',(key,'[]'))
        initial=runner.dump(tasks);tasks.close()
    # These committed migration cases use the historical absent-switch config.
    # Explicit note_chain toggles are covered by the shared note-chain cases.
    installation = location.example_config()
    installation.pop('note_chain', None)
    return dict(schema_version=1, id='collection-'+name, stage='collection', operation=operation, source_test=SOURCE,
                task_id='collection-task', now=runner.NOW, workflow='e'*64, installation=installation,
                config=dict(paused=False,kinds={'research':True},max_active=2,agent_template={}),
                initial_rows=initial,initial_files={},adapter_attributes={'releases':{'repo':'fixture/repo'}},
                constants={'managed.control.ARTIFACT_WORKERS':1},provider=dict(result=result(),retire={'agent_id':'agt_original','deleted':True,'stopped':True,'errors':[]}),script=[])


def row(case):return case['initial_rows']['tasks']['rows'][0]


def deferral_cases():
    for name in ('free','full','legacy','free-unprioritized','full-unprioritized','legacy-unprioritized',
                 'settled','settled-full','settled-legacy','settled-history','urgent','owned-sandbox'):
        c=base('deferrals-'+name,'advance','awaiting-review',dict(agent_id='agt_original',
            pool_sandbox_id='sbx_notes',result=result(),cleanup={'stopped':True}))
        c.update(tick_seconds=210,trace_order=True,pool_available=['sbx_notes'])
        c['initial_files']['tables/contacts.json']=base64.b64encode(b'{"contacts":[]}').decode()
        c['initial_files']['tables/refusals.json']=base64.b64encode(b'{"refusals":[]}').decode()
        c['config'].update(max_active=24,sandbox_pool={'max_sandboxes':1,'agents_per_sandbox':10,
            'prioritize_correspondence_notes':not name.endswith('unprioritized'),
            'groups':[{'name':'notes','kinds':['reply','research','firstcontact','shortnote','mathesis'],'max_sandboxes':1}]})
        if not name.startswith('legacy') and name!='settled-legacy':c['config']['advance']={}
        original=row(c)
        def add(task,state,data,kind='research'):
            rr=copy.deepcopy(original);rr.update(id=task,owner=task,state=state,data=data,kind=kind)
            rr['request'].update(id=task,owner=task,kind=kind);rr['request_hash']=digest(rr['request'])
            c['initial_rows']['tasks']['rows'].append(rr)
            return rr
        # Deletion confirmations remain real work; settled rows retain handles
        # solely as evidence. Exercise both with a backlog larger than a tick.
        for i in range(300):
            task='bookkeeping-'+str(i).zfill(3)
            state,kind=(('revising','shortnote'),('round-complete','shortnote'),('verified','mathesis'),('held','research'))[i%4]
            data=dict(agent_id='agt_'+task,pool_sandbox_id='sbx_notes',result=result(task),
                      cleanup={'stopped':True,'deleted':name.startswith('settled')})
            if state=='revising':data['continuation_id']='continuation-'+str(i)
            if i==3 and name.startswith('settled'):
                data.pop('result');data.update(response_id='resp_deleted',
                    reason=control.RESULT_REPAIR_REASON+'synthetic')
            if i==0 and name=='settled-history':
                data['execution_history']=[{'agent_id':'agt_historical'}]
            add(task,state,data,kind)
        # The anchor is just a fixture handle, not another cleanup unit.
        original['data']['cleanup']['deleted']=True
        previous=['bookkeeping-'+str(i).zfill(3) for i in range(300)]
        if name=='urgent':
            add('observe','running',dict(agent_id='agt_observe',response_id='resp_observe'))
            add('collect','running',dict(agent_id='agt_collect',response_id='resp_collect',
                completed_response={'response_id':'resp_collect','text':json.dumps(result('collect'))}))
            # A slot-holding row still needing its original Agent stays first.
            add('needs-agent','held',dict(agent_id='agt_needed',response_id='resp_needed',
                reason=control.RESULT_REPAIR_REASON+'synthetic',repair_error='synthetic'))
            previous+=['observe','collect','needs-agent']
            c['provider']['response_status']='in_progress'
        if name=='owned-sandbox':
            add('owned','verified',dict(agent_id='agt_owned',owned_sandbox_id='sbx_owned',result=result('owned'),
                cleanup={'stopped':True,'deleted':True}))
            previous.insert(0,'owned')
        if name.startswith('full') or name=='settled-full':
            for i in range(10):add('occupant-'+str(i),'held',dict(agent_id='agt_occupant_'+str(i),
                response_id='resp_occupant_'+str(i),pool_sandbox_id='sbx_notes'))
        add('queued','queued',{})
        previous+=['queued'];c['previous_units']={'advance':previous}
        # Keep all 300 saved rows while crossing the stage deadline in two
        # retirements. Each retirement checkpoints the complete logical ledger.
        c['provider']['retire_seconds']=105
        for state in c['initial_rows']['pipeline_state']['rows']:
            if state['key']=='sandbox_pool':state['payload']=[dict(sandbox_id='sbx_notes',workspace_id='ws_notes',
                group='notes',state='active',agents_placed=1,idle_since=0)]
        c['saved_input']={'generation':7,'digest':digest(c['initial_rows']),'logical_digest':digest(c['initial_rows'])}
        yield c


def firstcontact_cases():
    contacts = json.loads((ROOT/'rust/parity/firstcontact_body.json').read_text())['contacts'][:2]
    packet = json.loads((ROOT/'managed/tests/fixtures/letter.json').read_text())
    packet.update(to=[contacts[0]['email']], cc=[contacts[1]['email']])
    body = (ROOT/'managed/tests/fixtures/firstcontact.txt').read_text().replace(
        'Professor Example', 'Professor Rowan and Dr. Vale')
    previous = body.replace('connects knowledge', 'connects papers').replace(
        'Example Research Group', 'Example Library').replace('More broadly,', 'In this project,')
    for label, text in [('valid', body), ('opening', body.replace('connects knowledge', 'connects results')),
                        ('cc', body.replace('Dr. Vale', 'Professor Vale')),
                        ('previous', previous), ('previous-cc', previous.replace('Dr. Vale', 'Prof. Vale')),
                        ('previous-current', body)]:
        case = base('firstcontact-' + label)
        task = row(case)
        case['workflow'] = control.workflow('firstcontact')
        case['config']['kinds'] = {'firstcontact': True}
        case['config']['mathesis'] = case['installation']['mathesis']
        task['kind'] = 'firstcontact'
        task['request'].update(kind='firstcontact', workflow_hash=case['workflow'],
            inputs=dict(to=packet['to'], cc=packet['cc'], recipient_emails=packet['to']+packet['cc']))
        if label.startswith('previous'):
            task['request'].update(workflow_hash='b'*64, policy_revision='c'*40)
            identity = {'firstcontact_opening_terms': ['example library'],
                        'firstcontact_signature': previous.rstrip().split('\n\n')[-1]}
            task['data']['prompt'] = 'PRIVATE DATA LOCATIONS AND IDENTITY:\n' + canonical({
                'identity': identity, 'mathesis_url': case['config']['mathesis']['base_url'].rstrip('/') + '/'})
        task['request_hash'] = digest(task['request'])
        for table, records in [('contacts', contacts), ('refusals', [])]:
            case['initial_files']['tables/'+table+'.json'] = base64.b64encode(
                canonical({table:records}).encode()).decode()
        case['provider']['result'].update(packet=dict(packet, body=text),
            routing=dict(mail='auto', questions=[], independent_submission=None))
        yield case


def candidates():
    yield from firstcontact_cases()
    from chain_order import collection_cases
    yield from collection_cases()
    yield from deferral_cases()
    yield base('completed-empty')
    c=base('source-staging','advance','held',dict(agent_id='agt_original',prompt='Synthetic prompt',
        result={**result(),'outcome':'hold','report':'Source staging unavailable: HTTP 502'},
        cleanup={'deleted':True},source_staging_retries=2,source_staging_held_at=runner.NOW-1800))
    for name,extra in [('early',dict(source_staging_held_at=runner.NOW-1799)),
                       ('exhausted',dict(source_staging_retries=3)),
                       ('reviewed',dict(review={'verdict':'HOLD'})),
                       ('attempted',dict(delivery_attempt={})),
                       ('draft',dict(draft_receipt={})),('sent',dict(sent_receipt={}))]:
        other=copy.deepcopy(row(c))
        other['id']=other['request']['id']=other['data']['result']['task_id']=name
        other['request_hash']=digest(other['request'])
        other['data'].update(agent_id='agt_'+name,**extra)
        c['initial_rows']['tasks']['rows'].append(other)
    yield c
    for refusals in (0,1,2):
        c=base('read-capacity-'+str(refusals),'read')
        c['artifact']=artifact();c['provider']['files']={'evidence.txt':base64.b64encode(b'synthetic evidence').decode()}
        c['provider']['artifact_errors']=[{'type':'RuntimeError','message':'file_capacity'}]*refusals
        yield c
    c=base('final-message-only');c['provider']['output']=[{'type':'message','content':[{'type':'output_text','text':'old progress'}]},{'type':'tool','content':[]},{'type':'message','content':[{'type':'output_text','text':json.dumps(result())}]}];yield c
    c=base('read-capacity-deferred','read');c['artifact']=artifact();c['read_remaining']=2;c['read_unit_remaining']=240;c['provider']['artifact_errors']=[{'type':'RuntimeError','message':'file_capacity'}];yield c
    for code, message in [
        ('insufficient_credits', 'The model billing account has insufficient credits (HTTP 402).'),
        ('upstream_rate_limited', 'The upstream model service is limiting requests.'),
        ('upstream_unavailable', 'The upstream model service is temporarily unavailable.'),
        ('upstream_timeout', 'The upstream model service timed out.'),
        ('runtime_lost', 'The Agent runtime was lost.'),
        ('agent_turn_no_progress', 'The Agent turn made no progress.'),
        ('provider_turn_failed', 'The provider reported an error while processing this Turn.'),
        ('agent_log_capacity_exceeded', 'This Agent cannot continue because its conversation history is full.'),
        ('request_too_large', 'Request exceeds the limit.'),
        ('payload_too_large', 'Payload exceeds the limit.'),
        ('context_length_exceeded', 'Context exceeds the limit.'),
        ('input_too_large', 'Input exceeds the limit.'),
        ('prompt_too_large', 'Prompt exceeds the limit.'),
        ('AGENT_TURN_FAILED', 'Transport error'),
        ('Agent_Turn_Failed', '402 Payment Required'),
    ]:
        for operation in (('classify','advance') if code in {'runtime_lost','provider_turn_failed','agent_turn_no_progress'} else ('classify',)):
            c=base(operation+'-'+code.lower().replace('_','-')+('-credit' if message.startswith('402') else ''),operation)
            c['provider']['response_error']={'code':code,'message':message}
            yield c
    for attempt in range(3):
        c=base('turn-continue-'+str(attempt),'advance')
        c['provider']['response_error']={'code':'agent_turn_failed','message':'The Agent run failed.'}
        if attempt:
            row(c)['data']['turn_continuations']=attempt
        yield c
    for name in ('replay','lost','wait'):
        c=base('turn-'+name,'advance','admission-unknown')
        row(c)['data'].update(turn_continuations=1,
            turn_commands=[dict(command_key='saved-continuation-key',prompt='Continue the original task.',
                                source_response_id='resp_original')],
            recovery=dict(status='retry-scheduled',attempts=1,error_class='turn-failed',
                          next_at=c['now']+int(name=='wait')))
        if name=='lost':c['provider']['admit_error']={'type':'TimeoutError','message':'Receipt lost'}
        yield c
    for status in ('stopped','deleted','failed','ready','paused','starting','refused','replay-refused'):
        replay=status=='replay-refused'
        c=base('turn-runtime-'+status,'advance','admission-unknown' if replay else 'admitting')
        c['tick_seconds']=15
        error={'code':'provider_turn_failed' if replay else 'runtime_lost'}
        row(c)['data'].update(turn_continuations=1,response_error=error,response_status='failed',
            turn_commands=[dict(command_key='original-key',prompt='Continue.',error=error,
                                source_response_id='resp_original')],
            recovery=dict(status='retry-scheduled',attempts=1,error_class='turn-failed',next_at=c['now']))
        if status.endswith('refused'):
            body={'error':{'code':'agent_command_not_admissible'}}
            c['provider']['admit_error']=dict(type='HTTPError',status=409,message='HTTP Error 409: Conflict',
                body=base64.b64encode(json.dumps(body).encode()).decode())
        else:c['provider']['probe_status']=status
        yield c
    for name in ('corrected','repair-limit','lost-repair','replay-repair'):
        c=base('advance-'+name,'advance','held',dict(agent_id='agt_original',response_id='resp_original',response_text=json.dumps(result(unexpected=True)),reason=control.RESULT_REPAIR_REASON+'old diagnosis',repair_error='Exact original error',repair_attempts=1 if name=='repair-limit' else 0))
        if name=='repair-limit':c['provider']['result']['unexpected']=True
        if name=='lost-repair':c['provider']['admit_error']={'type':'TimeoutError','message':'Repair accepted; observation lost'}
        if name=='replay-repair':
            # The original saved repair command is resumed after restoration.
            d=row(c)['data'];d['repairs']=[dict(command_key='original-repair-key',prompt='Exact saved correction prompt',source_response_id='resp_original',error='Exact original error',response_text=d['response_text'])]
            d['repair_attempts']=1;row(c)['state']='admission-unknown'
        yield c
    for name, bad in [('extra-key',result(unexpected=True)),('missing-packet',{k:v for k,v in result().items() if k!='packet'}),('not-object',[]),('invalid-json','{'),('hold',dict(result(),outcome='hold'))]:
        c=base(name);c['provider']['result']=bad;yield c
    for name in ('new-artifact','preserved-artifact','verified-artifact','bad-readback','immutable-conflict','file-runtime-not-ready','hold-readback-failure','readback-timeout','two-artifacts'):
        c=base(name);a=artifact();c['provider']['result']['artifacts']=[a];c['provider']['files']={a['name']:base64.b64encode(b'synthetic evidence').decode()}
        if name=='two-artifacts':
            b=artifact('second.txt',b'second');c['provider']['result']['artifacts'].append(b);c['provider']['files'][b['name']]=base64.b64encode(b'second').decode()
        if name.startswith(('preserved','verified')):row(c)['data']['artifact_progress']={control.artifact_key(SimpleNamespace(repo='fixture/repo'),a):name.split('-')[0]}
        if name in {'bad-readback','hold-readback-failure'}:c['provider']['corrupt']=True
        if name=='hold-readback-failure':c['provider']['result']['outcome']='hold'
        if name=='immutable-conflict':c['provider']['preserve_error']={'type':'ValueError','message':'Existing immutable task artifact differs'}
        if name=='file-runtime-not-ready':c['provider']['artifact_errors']=[{'type':'RuntimeError','message':'file_runtime_not_ready'}]
        if name=='readback-timeout':c['provider']['read_error']={'type':'TimeoutError','message':'Synthetic read timeout'}
        yield c
    c=base('batch-preserves-successful-siblings');c['tick_seconds']=540;c['serial_schedule']=True;c['constants']['managed.control.ARTIFACT_WORKERS']=4
    c['provider']['files']={};c['provider']['result']['artifacts']=[]
    for index in range(4):
        name=f'file{index}.txt';raw=f'synthetic {index}'.encode();c['provider']['result']['artifacts'].append(artifact(name,raw));c['provider']['files'][name]=base64.b64encode(raw).decode()
    c['provider']['preserve_errors']={'file1.txt':{'type':'ValueError','message':'Synthetic sibling preservation failure'}}
    yield c
    for name in ('unit-expired','stage-expired','timeout-at-deadline','restored-completion','no-budget','rounding'):
        c=base('budget-'+name,'advance' if name=='no-budget' else 'collect');c['tick_seconds']=0 if name=='no-budget' else 540
        a=artifact();c['provider']['result']['artifacts']=[a];c['provider']['files']={'evidence.txt':base64.b64encode(b'synthetic evidence').decode()}
        if name in {'unit-expired','stage-expired'}:c['provider']['artifact_elapsed']=240 if name=='unit-expired' else 540
        if name=='timeout-at-deadline':c['provider']['read_elapsed']=240;c['provider']['read_error']={'type':'TimeoutError','message':'Synthetic expired read'}
        if name=='rounding':c['provider']['artifact_elapsed']=0.0005;c['provider']['corrupt']=True
        if name=='restored-completion':row(c)['data']['completed_response']={'response_id':'resp_original','text':json.dumps(c['provider']['result'])}
        yield c
    for name in ('expanded','invalid-json','invalid-packet','wrong-thread','existing-release'):
        c=base('packet-'+name)
        rr=row(c);rr['kind']='reply';rr['request']['kind']='reply';rr['request']['inputs']={'thread_id':'thread-1','latest_inbound_message_id':'<inbound-1>','user_decision_ever':True};rr['request_hash']=digest(rr['request']);c['config']['kinds']={'reply':True}
        packet=json.loads((ROOT/'managed/tests/fixtures/letter.json').read_text());packet.update(kind='reply',thread_id='wrong' if name=='wrong-thread' else 'thread-1',latest_inbound_message_id='<inbound-1>',user_decision_ever=True)
        if name=='invalid-packet':packet.pop('body')
        raw=b'{invalid JSON' if name=='invalid-json' else canonical(packet).encode()
        a=artifact('packet.json',raw,agent=name!='existing-release');a['role']='mail-packet'
        c['provider']['result'].update(packet={'artifact':'packet.json'},artifacts=[a],routing={'mail':'auto','questions':[],'independent_submission':None})
        c['provider']['files']={'packet.json':base64.b64encode(raw).decode()};yield c
    for name in ('valid','unknown','missing','duplicate','cached-invalid','manifest-precedence'):
        c=base('metadata-'+name);c['tick_seconds']=540;rr=row(c);rr['kind']='shortnote';rr['request']['kind']='shortnote';rr['request']['inputs']={'note_round':'draft'};rr['request_hash']=digest(rr['request']);c['config']['kinds']={'shortnote':True}
        meta={'id':'alpha','revision':1,'problem_ids':['alpha'],'topic':'Question','title':'Synthetic theorem','creators':[{'name':'Example Author'}],'abstract':'Checked argument.','summary':'Checked result.','license':'cc-by-4.0','evidence_url':'https://example.invalid/proof'}
        if name in {'unknown','cached-invalid'}:meta['unknown']=True
        if name=='missing':meta.pop('title')
        if name=='manifest-precedence':meta={'unused':True}
        raw=canonical(meta).encode()
        if name=='duplicate':raw=raw[:-1]+b',"revision":1}'
        blobs=[('metadata.json',raw,'evidence'),('note.tex',b'Synthetic source','note-tex'),('note.pdf',b'%PDF-Synthetic','note-pdf')]
        if name=='manifest-precedence':blobs.append(('handoff.json',b'{}','handoff'))
        c['provider']['result']['artifacts']=[];c['provider']['files']={}
        for filename,raw,role in blobs:
            a=artifact(filename,raw,agent=name!='cached-invalid');a['role']=role;c['provider']['result']['artifacts'].append(a);c['provider']['files'][filename]=base64.b64encode(raw).decode()
            if name=='cached-invalid':rr['data'].setdefault('artifact_progress',{})[control.artifact_key(SimpleNamespace(repo='fixture/repo'),a)]='verified'
        yield c
    for name, changes in [('ordinary',{}),('paused',{'paused':True}),('disabled',{'kinds':{}}),('capacity',{'max_active':0})]:
        c=base('repair-'+name,'repair','held',dict(agent_id='agt_original',response_id='resp_original',response_text=json.dumps(result(unexpected=True)),reason=control.RESULT_REPAIR_REASON+'old diagnosis'))
        c['config'].update(changes);yield c
    for name, changes in [('second',{'repair_attempts':1,'repair_error':'Exact prior diagnosis'}),('exhausted',{'repair_attempts':2}),('deleted',{'cleanup':{'deleted':True}}),('missing-agent',{'agent_id':None}),('missing-response',{'response_id':None})]:
        c=base('repair-'+name,'repair','held',dict(dict(agent_id='agt_original',response_id='resp_original',response_text=json.dumps(result(unexpected=True)),reason=control.RESULT_REPAIR_REASON+'old diagnosis'),**changes));yield c
    for attempts in (0,1,2):
        c=base('retire-refusal-'+str(attempts),'retire','awaiting-review',dict(agent_id='agt_original',result=result(),cleanup={'cleanup_attempts':attempts}))
        c['provider']['retire']={'agent_id':'agt_original','deleted':False,'stopped':False,'errors':[{'action':'stop','status':409}]};yield c
    refusal={'action':'stop','status':409,'error':{'code':'agent_not_ready'}}
    for action,count in [('stop',0),('delete',12)]:
        cleanup={'cleanup_attempts':2,'not_ready_retries':count}
        c=base('retire-not-ready-'+action,'retire','awaiting-review',
               dict(agent_id='agt_original',result=result(),cleanup=cleanup))
        c['provider']['retire']={'agent_id':'agt_original','deleted':False,
                                 'errors':[dict(refusal,action=action)]}
        yield c
    legacy={'cleanup_attempts':3,'status':'paused','errors':[refusal],
            'operator_check':{'kind':'cma-agent-cleanup',
                'reason':'Agent or owned Sandbox retirement did not complete after three bounded attempts'}}
    for state in ('paused','error','missing','gone','sandbox-missing','sandbox-gone',
                  'stopped','failed','mixed','deferred'):
        cleanup=copy.deepcopy(legacy)
        if state=='mixed':cleanup['errors'].append(dict(refusal,error={'code':'other'}))
        if state=='deferred':cleanup['next_at']=runner.NOW+1
        if state=='stopped':cleanup['errors'][0]['action']='delete'
        c=base('retire-probe-'+state,'retire','awaiting-review',
               dict(agent_id='agt_original',result=result(),pool_sandbox_id='sbx_pool',cleanup=cleanup))
        if state=='error':c['provider']['probe_error']={'type':'TimeoutError','message':'Synthetic timeout'}
        elif state.endswith(('missing','gone')):
            sandbox=state.startswith('sandbox-')
            resource='sandbox' if sandbox else 'agent'
            body={'code':resource+'_not_found'} if state.endswith('gone') else {'detail':'Not Found'}
            if sandbox:c['provider']['probe_status']='stopped'
            c['provider']['sandbox_error' if sandbox else 'probe_error']={
                'type':'HTTPError','message':'HTTP Error 404: Synthetic refusal','status':404,
                'body':base64.b64encode(json.dumps(body).encode()).decode()}
        else:c['provider']['probe_status']=state
        yield c
    routing={'agent_id':'agt_original','status':'paused','errors':[refusal],
             'cleanup_attempts':0,'not_ready_retries':1,'next_at':runner.NOW,
             'operator_check':{'kind':'cma-sandbox-cleanup','sandbox_id':'sbx_pool',
                 'reason':'Sandbox GET returned an unclassified 404; verify CMA routing/resource shape'}}
    c=base('retire-probe-routing-404','retire','awaiting-review',
           dict(agent_id='agt_original',result=result(),pool_sandbox_id='sbx_pool',cleanup=routing))
    c['provider']['probe_status']='stopped'
    yield c
    variants={
        'observation-fallback':{'pool_sandbox_id':'sbx_pool','cleanup':{
            'not_ready_pending':True,'not_ready_retries':1,'errors':[refusal]}},
        'rearm':{'cleanup':legacy},
        'already-rearmed':{'cleanup':dict(legacy,not_ready_rearmed=True)},
        'original':{},'owned':{'owned_sandbox_id':'sbx_legacy'},'pooled':{'owned_sandbox_id':'sbx_legacy','pool_sandbox_id':'sbx_pool'},
        'ack':{'execution_restart':'retry-1','cleanup':{'operator_check_acknowledged':'f'*64,'cleanup_attempts':1}},
        'operator-hold':{'cleanup':{'operator_check':{'reason':'verify'}}},'refusal-limit':{'cleanup':{'cleanup_attempts':3}},
        'accepted-delete':{'cleanup':{'delete_outcome':'accepted','cleanup_attempts':3,'operator_check':{'reason':'observe'}}},
        'uncertain-stop':{'cleanup':{'stop_outcome':'uncertain','stop_key':'original-stop-key','status':'ready'}},
        'deleted':{'cleanup':{'deleted':True}},'future':{'cleanup':{'next_at':runner.NOW+1}},
        'repair-pending':{'response_id':'resp_original'},'repair-exhausted':{'response_id':'resp_original','repair_attempts':2,'reason':control.RESULT_REPAIR_REASON+'bad'},
    }
    for name,changes in variants.items():
        d=dict(agent_id='agt_original',result=result());d.update(changes)
        state='awaiting-review'
        if name.startswith('repair-'):d.pop('result');state='held'
        c=base('retire-'+name,'retire',state,d);yield c
    for error in ('RuntimeError','TimeoutError','URLError'):
        for prior in (0,2):
            c=base('retire-'+error+'-'+str(prior),'retire','awaiting-review',dict(agent_id='agt_original',result=result(),cleanup={'transport_retries':prior,'cleanup_attempts':prior}))
            c['provider']['retire_error']={'type':error,'message':'Synthetic cleanup failure'};yield c
    for status in (401,408,429,500,502,503,504,403):
        c=base('retire-http-'+str(status),'retire','awaiting-review',dict(agent_id='agt_original',result=result()))
        c['provider']['retire_error']={'type':'HTTPError','message':f'HTTP Error {status}: Synthetic refusal','status':status,'body':''};yield c
    for name,cleanup in [('active',{}),('uncertain-stop',{'transport_retries':1,'transport_error_class':'network','transport_error':'TimeoutError: stop response lost','next_at':runner.NOW+60}),('accepted-stop',{'agent_id':'agt_original','errors':[]}),('stopped',{'stopped':True}),('stopping',{'status':'stopping'}),('error',{'agent_id':'agt_original','errors':['refused']})]:
        c=base('slot-'+name,'slot','running' if name=='active' else 'awaiting-review',dict(agent_id='agt_original',sandbox_id='sbx_pool',cleanup=cleanup));c['entry']={'sandbox_id':'sbx_pool'}
        if name=='uncertain-stop':
            # Python raises before returning cleanup; Rust retains the lost stop's handle.
            c['rust_cleanup']=dict(agent_id='agt_original',stopped=False,deleted=False,errors=[],cleanup_started_at=runner.NOW,status='ready',stop_outcome='uncertain',stop_key='original-stop',stop_transport_error={'action':'stop','status':None,'error':'null'})
        yield c
    for name,count,state in [('one',1,'superseded'),('bound',8,'superseded'),('errors',2,'held'),('deleted',1,'held'),('current',1,'held'),('active',1,'running')]:
        history=[{'agent_id':'agt_history_'+str(i)} for i in range(count)]
        if name=='errors':history[0]['cleanup_errors']=3
        if name=='deleted':history[0]['cleanup']={'deleted':True}
        d={'execution_history':history}
        if name=='current':d['agent_id']=history[0]['agent_id'];d['cleanup']={'deleted':True}
        if name=='active':d.update(agent_id='agt_original',response_id='resp_original')
        c=base('history-'+name,'advance',state,d);c['saved_input']={'generation':7,'digest':digest(c['initial_rows']),'logical_digest':digest(c['initial_rows'])};yield c
    for name in ('tiers','saved-deferrals','priority-queued','saved-completion','slow-observation','window-reset','window-expired','stage-limit','history-quota','pool-observe'):
        c=base('order-'+name,'advance','awaiting-review',dict(agent_id='agt_original',result=result(),cleanup={'stopped':True}))
        c['tick_seconds']=30 if name=='stage-limit' else 540
        original=row(c)
        def add(task,state,data):
            rr=copy.deepcopy(original);rr.update(id=task,owner=task,state=state,data=data)
            rr['request'].update(id=task,owner=task);rr['request_hash']=digest(rr['request']);c['initial_rows']['tasks']['rows'].append(rr)
        add('queued','queued',{})
        add('slot-holder','awaiting-review',dict(agent_id='agt_slot',result=result('slot-holder')))
        add('running','running',dict(agent_id='agt_running',response_id='resp_running'))
        add('history','superseded',dict(execution_history=[dict(agent_id='agt_history_'+str(i)) for i in range(8 if name=='history-quota' else 1)]))
        c['saved_input']={'generation':7,'digest':digest(c['initial_rows']),'logical_digest':digest(c['initial_rows'])}
        if name in {'saved-deferrals','priority-queued','saved-completion'}:c['previous_units']={'advance':['history-history-0','collection-task','running']}
        if name=='priority-queued':c['config']['sandbox_pool']={'max_sandboxes':1,'agents_per_sandbox':6,'prioritize_correspondence_notes':True,'groups':[{'name':'mail','kinds':['reply','research'],'max_sandboxes':1}]}
        if name=='slow-observation':c['provider']['response_elapsed']=25
        if name=='saved-completion':
            c['initial_rows']['tasks']['rows'][-2]['data']['completed_response']={'response_id':'resp_running','text':json.dumps(result('running'))}
        if name in {'window-reset','window-expired','stage-limit'}:
            add('later','running',dict(agent_id='agt_later',response_id='resp_later',completed_response={'response_id':'resp_later','text':json.dumps(result('later'))}))

            c['queued_elapsed']=130 if name=='window-reset' else 1
            a=artifact();c['provider']['result']['artifacts']=[a];c['provider']['files']={'evidence.txt':base64.b64encode(b'synthetic evidence').decode()}
            c['provider']['artifact_elapsed']=150 if name=='window-expired' else 40 if name=='stage-limit' else 131
        if name in {'tiers','pool-observe'}:
            add('unhealthy','awaiting-review',dict(agent_id='agt_unhealthy',result=result('unhealthy'),pool_sandbox_id='sbx_unhealthy'))
            c['config']['sandbox_pool']={'max_sandboxes':2,'agents_per_sandbox':6}
            for state in c['initial_rows']['pipeline_state']['rows']:
                if state['key']=='sandbox_pool':state['payload']=[{'sandbox_id':'sbx_unhealthy','state':'credential_rotating','agents_placed':1,'idle_since':0}]
            c['saved_input']={'generation':7,'digest':digest(c['initial_rows']),'logical_digest':digest(c['initial_rows'])}
        c['saved_input']={'generation':7,'digest':digest(c['initial_rows']),'logical_digest':digest(c['initial_rows'])}
        yield c
    for name in ('free-slot','full-group','budget','two-ticks','credit-block','credit-probe','quarter','legacy','default','saved','saved-full-group','reserved','disabled','paused','max-active','unobserved','other-group','mixed-groups','no-queue','slow-error','held','failed','owner-busy','retry-wait'):
        c=base('admission-'+name,'advance','awaiting-review',dict(agent_id='agt_original',sandbox_id='sbx_notes',pool_sandbox_id='sbx_notes',result=result()))
        c['tick_seconds']=100;c['trace_order']=True;c['config']['max_active']=10
        c['config']['sandbox_pool']={'max_sandboxes':2,'agents_per_sandbox':2 if name in {'full-group','saved-full-group','mixed-groups'} else 3 if name=='reserved' else 10,
            'groups':[{'name':'notes','kinds':['research'],'max_sandboxes':1},{'name':'mail','kinds':['reply'],'max_sandboxes':1}]}
        if name!='legacy':c['config']['advance']={} if name=='default' else {'retire_budget_fraction':0.5}
        if name=='quarter':c['config']['advance']['retire_budget_fraction']=0.25
        original=row(c)
        if name in {'held','failed'}:original['state']=name
        def add(task,state,data,kind='research'):
            rr=copy.deepcopy(original);rr.update(id=task,owner=task,state=state,data=data,kind=kind)
            rr['request'].update(id=task,owner=task,kind=kind);rr['request_hash']=digest(rr['request']);c['initial_rows']['tasks']['rows'].append(rr)
        if name!='no-queue':add('queued','queued',{})
        for i in range(3 if name in {'budget','slow-error','two-ticks','credit-block','credit-probe'} else 1):
            add('retire-'+str(i),'awaiting-review',dict(agent_id='agt_retire_'+str(i),pool_sandbox_id='sbx_notes',result=result('retire-'+str(i))))
        add('running','running',dict(agent_id='agt_running',response_id='resp_running'))
        if name=='owner-busy':c['initial_rows']['tasks']['rows'][-1]['owner']='queued'
        if name=='retry-wait':c['initial_rows']['tasks']['rows'][1]['data']['recovery']={'status':'retry-scheduled','next_at':runner.NOW+60}
        add('history','superseded',dict(execution_history=[{'agent_id':'agt_history'}]))
        if name in {'other-group','mixed-groups'}:
            c['config']['kinds']['reply']=True
            add('mail-retire','awaiting-review',dict(agent_id='agt_mail',pool_sandbox_id='sbx_mail',result=result('mail-retire')),'reply')
            if name=='mixed-groups':add('mail-queued','queued',{},'reply')
        if name=='saved':c['previous_units']={'advance':['collection-task','history-history-0']}
        if name=='saved-full-group':c['previous_units']={'advance':['collection-task']}
        if name=='reserved':c['reserve_review_slots']=1
        if name=='disabled':c['config']['kinds']['research']=False
        if name=='paused':c['config']['paused']=True
        if name=='max-active':c['config']['max_active']=1
        if name in {'credit-block','credit-probe'}:
            c['initial_rows']['pipeline_state']['rows'].append({'key':'credit_block','payload':{
                'since':runner.NOW-60,'last_probe_at':runner.NOW,'probe_task':'blocked-probe' if name=='credit-block' else None}})
            c['tick_seconds']=300
            c['config']['advance']['retire_budget_fraction']=0.1
        c['pool_available']=['sbx_notes','sbx_mail']
        if name=='unobserved':c['pool_available']=[]
        for state in c['initial_rows']['pipeline_state']['rows']:
            if state['key']=='sandbox_pool':state['payload']=[{'sandbox_id':'sbx_'+group,'workspace_id':'ws_'+group,'group':group,'state':'active','agents_placed':1,'idle_since':0} for group in ('notes','mail')]
        c['provider']['retire_seconds']=25 if name in {'budget','quarter','slow-error','legacy','no-queue','two-ticks','credit-block','credit-probe'} else 0
        if name=='two-ticks':c['provider']['response_status']='in_progress'
        if name=='slow-error':c['provider']['retire_error']={'type':'TimeoutError','message':'Synthetic slow retirement'}
        c['saved_input']={'generation':7,'digest':digest(c['initial_rows']),'logical_digest':digest(c['initial_rows'])}
        if name=='two-ticks':
            c['id']='collection-admission-two-ticks-1'
            first=capture(copy.deepcopy(c))
            yield c
            c=copy.deepcopy(c);c['id']='collection-admission-two-ticks-2'
            c['initial_rows']=first['expected_final_rows'];c['previous_units']=first['tick_state']['pending']
            c['now']+=1800;c['provider']['response_status']='completed'
            c['saved_input']={'generation':8,'digest':digest(c['initial_rows']),'logical_digest':digest(c['initial_rows'])}
        yield c
    c=base('history-reactivated','advance','held',dict(agent_id='agt_original',response_id='resp_original',response_text=json.dumps(result(unexpected=True)),reason=control.RESULT_REPAIR_REASON+'old diagnosis',repair_error='Exact original error',execution_history=[{'agent_id':'agt_history_old'}]))
    rr=copy.deepcopy(row(c));rr.update(id='other-history',state='superseded',owner='other',data={'execution_history':[{'agent_id':'agt_other_'+str(i)} for i in range(6)]});rr['request'].update(id='other-history',owner='other');rr['request_hash']=digest(rr['request']);c['initial_rows']['tasks']['rows'].append(rr)
    c['provider']['response_status']='in_progress';c['saved_input']={'generation':7,'digest':digest(c['initial_rows']),'logical_digest':digest(c['initial_rows'])};yield c
    for checked in (False,True):
        c=base('failed-credit-'+str(checked),'retire','failed',dict(agent_id='agt_original',response_id='resp_original',reason='Original CMA response ended failed',credit_checked=checked))
        # Recovery itself is outside this slice; decline its read unit.
        yield c
    for kind in ('reply','firstcontact','research'):
        c=base('mailbox-wait-'+kind,'advance','held',dict(agent_id='agt_original',result=result(),mailbox_retry={'status':'scheduled','next_at':runner.NOW+30}))
        rr=row(c);rr['kind']=kind;rr['request']['kind']=kind;rr['request_hash']=digest(rr['request']);c['config']['kinds']={kind:True};yield c
    for name in ('hold','incomplete','retire','retire-timeout','cross-stage','cross-unit'):
        c=base('slow-'+name,'retire' if name.startswith('retire') else 'collect','awaiting-review' if name.startswith('retire') else 'running')
        c['tick_seconds']=30 if name=='cross-stage' else 540
        if name.startswith('retire'):row(c)['data']['result']=result();c['provider']['retire_elapsed']=25
        elif name=='incomplete':c['provider'].update(response_status='in_progress',response_elapsed=25)
        else:
            a=artifact();c['provider']['result']['artifacts']=[a];c['provider']['files']={'evidence.txt':base64.b64encode(b'synthetic evidence').decode()}
            c['provider']['artifact_elapsed']=25 if name=='hold' else 20
            c['provider']['read_elapsed']=40 if name=='cross-stage' else 240 if name=='cross-unit' else 25
            if name=='hold':c['provider']['result']['outcome']='hold';c['provider']['corrupt']=True
        if name=='retire-timeout':c['provider']['retire_error']={'type':'TimeoutError','message':'Synthetic slow retirement'}
        yield c
    for name in ('valid','stale-digest','stale-revision','bad-signature','duplicate'):
        check={'kind':'cma-agent-cleanup','reason':'verify original Agent'}
        c=base('ack-'+name,'ack','awaiting-review',dict(agent_id='agt_original',result=result(),cleanup={'operator_check':check,'cleanup_attempts':3,'transport_retries':3,'next_at':runner.NOW+60,'cleanup_started_at':1,'stop_key':'original-stop','stop_outcome':'uncertain'}))
        c['envelope']=dict(schema_version=1,task_id=c['task_id'],reason='Operator checked original handle',check_digest=digest(check),row_revision=row(c)['revision'])
        if name=='stale-digest':c['envelope']['check_digest']='0'*64
        if name=='stale-revision':c['envelope']['row_revision']-=1
        c['envelope']['signature']=hmac.new(b'secret',canonical(c['envelope']).encode(),hashlib.sha256).hexdigest()
        if name=='bad-signature':c['envelope']['signature']='0'*64
        if name=='duplicate':c['initial_rows']['control_events']['rows'].append({'id':digest(c['envelope']),'payload':c['envelope']})
        yield c


class Provider:
    def __init__(self, case):self.clock=[0.0];self.case=copy.deepcopy(case);self.errors=list(case['provider'].get('artifact_errors',[]));self.repo='fixture/repo'
    def request(self,path):
        provider=self.case['provider']
        if path.startswith('/api/v1/sandboxes/'):
            if 'sandbox_error' in provider:runner.raise_error(provider['sandbox_error'])
            return {'status':'active'}
        if 'probe_error' in provider:runner.raise_error(provider['probe_error'])
        return {'status':provider.get('probe_status','ready')}
    def response(self,response):
        p=self.case['provider'];self.clock[0]=p.get('response_elapsed',self.clock[0]);v=copy.deepcopy(p['result']);
        if 'response_error' in p:return {'status':'failed','error':p['response_error']}
        if response=='resp_running' and isinstance(v,dict):
            v['task_id']='running'
            for a in v['artifacts']:a['release_tag']='outreach-task-running'
        text=v if isinstance(v,str) else json.dumps(v)
        return {'status':p.get('response_status','completed'),'output':p.get('output',[{'type':'message','content':[{'type':'output_text','text':text}]}])}
    def admit(self,agent,prompt,key):
        if 'admit_error' in self.case['provider']:runner.raise_error(self.case['provider']['admit_error'])
        return {'response_id':'resp_repaired'}
    def artifact(self,agent,path,size,sha):
        if self.errors:runner.raise_error(self.errors.pop(0))
        self.clock[0]=self.case['provider'].get('artifact_elapsed',self.clock[0])
        return base64.b64decode(self.case['provider']['files'][path.rsplit('/',1)[-1]])
    def preserve_task(self,path,tag):
        if path.name in self.case['provider'].get('preserve_errors',{}):runner.raise_error(self.case['provider']['preserve_errors'][path.name])
        if 'preserve_error' in self.case['provider']:runner.raise_error(self.case['provider']['preserve_error'])
    def run(self,*args):
        p=self.case['provider'];self.clock[0]=p.get('read_elapsed',self.clock[0])
        if 'read_error' in p:runner.raise_error(p['read_error'])
        name=args[args.index('--pattern')+1];raw=base64.b64decode(p['files'][name]);raw=b'X'*len(raw) if p.get('corrupt') else raw
        (Path(args[args.index('--dir')+1])/name).write_bytes(raw)
    def retire(self,*args,**kw):
        self.clock[0]=self.case['provider'].get('retire_elapsed',self.clock[0])
        self.clock[0]+=self.case['provider'].get('retire_seconds',0)
        if 'retire_error' in self.case['provider']:runner.raise_error(self.case['provider']['retire_error'])
        return copy.deepcopy(self.case['provider']['retire'])


def capture(case):
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        root=Path(directory);folder=root/'ledger';folder.mkdir();tasks=Tasks(folder/'state.sqlite3',clock=lambda:case['now']);stack.callback(tasks.close);runner.load(tasks,case['initial_rows'])
        for name,raw in case['initial_files'].items():
            path=root/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(base64.b64decode(raw))
        used=[];old=tasks.update
        def update(*a,**kw):used.append([case['now'],case['now']]);return old(*a,**kw)
        stack.enter_context(patch.object(tasks,'update',update))
        p=Provider(case)
        class TimedCapture(Capture):
            def call(self,*a,**kw):
                index=len(self.entries);before=p.clock[0]
                try:return super().call(*a,**kw)
                finally:
                    if p.clock[0]!=before:self.entries[index]['clock_after']=p.clock[0]
        cap=TimedCapture()
        ledger=SimpleNamespace(tasks=tasks,clock=lambda:case['now'],folder=folder,releases=cap.proxy('releases',p),save=lambda *a,**kw:cap.call('ledger','save',lambda *a,**kw:None,a,kw))
        for target,value in case.get('constants',{}).items():stack.enter_context(patch(target,value))
        ledger._collection_clock=p.clock
        stack.enter_context(patch.object(control,'workflow',return_value=case['workflow']))
        if 'binding' in case:
            stack.enter_context(patch.object(control,'request_binding',return_value=case['binding']))
        stack.enter_context(runner.patch_sleep('managed.control.time',
                            lambda delay:cap.call('runtime','sleep',lambda d:None,(delay,),{})))
        error=None;value=None
        try:
            with redirect_stdout(io.StringIO()),redirect_stderr(io.StringIO()):value=execute(case,ledger,root,cap.proxy('cma',p))
        except BaseException as e:error=runner.error_value(e)
        case.update(runtime=ledger._collection_runtime,tick_state=getattr(ledger,'_collection_tick_state',None),script=cap.entries,update_times=used,error=error,expected_result=runner.encode(value),expected_final_rows=runner.logical(runner.dump(tasks)),expected_final_files=runner.files(root),expected_writes=runner.writes(cap.entries))
    runner.execute(case)
    return case


def extract():
    mapping=json.loads((ROOT/'scenarios/test-map.json').read_text());ids=[]
    for case in candidates():
        capture(case);ids.append(case['id']);(ROOT/'scenarios/cases'/(case['id']+'.json')).write_text(json.dumps(case,ensure_ascii=False,separators=(',',':'))+'\n')
    mapping[SOURCE]=ids;(ROOT/'scenarios/test-map.json').write_text(json.dumps(mapping,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'extracted':len(ids)}))


class CollectionTests(unittest.TestCase):
    def test_native_wait_does_not_consume_scripted_sleep(self):
        real_sleep = time.sleep
        script = runner.Script([], ROOT)
        with runner.patch_sleep('managed.control.time',
                                lambda delay: script.call('runtime', 'sleep', (delay,), {})):
            self.assertIs(time.sleep, real_sleep)
            self.assertIsNot(control.time.sleep, real_sleep)
            for _ in range(500):
                self.assertEqual(control.sandbox_lifecycle.native('retire-suffix', cleanup={}), '')

    def test_chain_order_survives_free_group_and_saved_passes(self):
        from chain_order import collection_cases
        for case in collection_cases():
            with self.subTest(case=case['id']):
                capture(case)
                self.assertIsNone(case['error'])
                visits=list(dict.fromkeys(r[1] for r in case['runtime'] if r[0]=='visit'))
                if case['id'].endswith('local-kinds-saved'):
                    self.assertEqual(visits, ['reply','triage'])
                    continue
                if case['id'].endswith('local-kinds-two-groups'):
                    self.assertEqual(visits, ['reply','science-a','triage','science-b'])
                    continue
                self.assertLess(visits.index('contact'),visits.index('revision'))
                self.assertLess(visits.index('mathesis'),visits.index('new-note'))
                if case['id'].endswith(('priority-lanes','followup')):
                    self.assertEqual(visits[:6:2],['reply','triage','correspondence'])
                if case['id'].endswith('followup'):
                    self.assertEqual(visits[3:6:2],['followup-note','followup-mathesis'])

    def test_saved_bookkeeping_cannot_starve_free_group(self):
        for case in deferral_cases():
            with self.subTest(case=case['id']):
                capture(case)
                self.assertIsNone(case['error'])
                visits=[r[1] for r in case['runtime'] if r[0]=='visit']
                name=case['id'].removeprefix('collection-deferrals-')
                if name in {'free','free-unprioritized','urgent','owned-sandbox'}:
                    self.assertLess(visits.index('queued'),visits.index('bookkeeping-000'))
                if name.startswith('full') or name.startswith('legacy'):
                    self.assertNotIn('queued',visits)
                    self.assertEqual(visits,['bookkeeping-000','bookkeeping-001'])
                    self.assertEqual(case['tick_state']['pending']['advance'][:298],
                        ['bookkeeping-'+str(i).zfill(3) for i in range(2,300)])
                if name.startswith('settled'):
                    bookkeeping={'bookkeeping-'+str(i).zfill(3) for i in range(300)}
                    self.assertTrue(bookkeeping.isdisjoint(visits))
                    self.assertIn('queued',visits)
                    retired=[e['args'][0] for e in case['script'] if e['adapter']=='cma' and e['method']=='retire']
                    self.assertEqual(retired,['agt_historical'] if name=='settled-history' else [])
                    self.assertFalse(case['tick_state']['pending'])
                if name=='urgent':
                    for task in ('observe','collect','needs-agent'):self.assertLess(visits.index(task),visits.index('queued'))
                if name=='owned-sandbox':
                    self.assertLess(visits.index('queued'),visits.index('owned'))
                    self.assertTrue(any(e['method']=='retire' and e['args'][0]=='agt_owned' for e in case['script']))

    def test_admissions_and_retirement_share(self):
        for case in candidates():
            if not case['id'].startswith('collection-admission-'):continue
            with self.subTest(case=case['id']):
                capture(case)
                self.assertIsNone(case['error'])
                name=case['id'].removeprefix('collection-admission-')
                visits=[r[1] for r in case['runtime'] if r[0]=='visit']
                if name in {'free-slot','budget','quarter','default','other-group','slow-error','held','failed'}:
                    self.assertEqual(visits[0],'running')
                    self.assertLess(visits.index('queued'),visits.index('collection-task'))
                    self.assertLess(visits.index('running',1),visits.index('collection-task'))
                if name in {'full-group','legacy','reserved','disabled','paused','max-active','unobserved','owner-busy','retry-wait'}:
                    self.assertLess(visits.index('collection-task'),visits.index('queued'))
                if name=='saved':
                    self.assertLess(visits.index('queued'),visits.index('collection-task'))
                    self.assertLess(visits.index('queued'),visits.index('history-history-0'))
                if name=='saved-full-group':
                    self.assertEqual(visits[0],'collection-task')
                    self.assertLess(visits.index('queued'),visits.index('retire-0'))
                if name=='other-group':self.assertLess(visits.index('queued'),visits.index('mail-retire'))
                if name=='mixed-groups':
                    self.assertLess(visits.index('mail-queued'),visits.index('collection-task'))
                    self.assertLess(visits.index('collection-task'),visits.index('queued'))
                    self.assertLess(visits.index('mail-queued'),visits.index('mail-retire'))
                retired=[e for e in case['script'] if e['adapter']=='cma' and e['method']=='retire']
                if name in {'budget','slow-error'}:
                    self.assertEqual(len(retired),2)
                    self.assertEqual(case['tick_state'],{'pending':{'advance':['queued']},'exhausted':False,'resume':None})
                    rows=case['expected_final_rows']['tasks']['rows']
                    for rr in rows:
                        if rr['id'].startswith('retire-'):self.assertNotIn('cleanup',rr['data'])
                    states=case['expected_final_rows']['pipeline_state']['rows']
                    self.assertFalse(any(r['key'].startswith('recheck:retire:retire-') for r in states))
                if name in {'legacy','no-queue'}:
                    self.assertEqual(len(retired),4)
                    self.assertEqual(case['tick_state']['pending'], {'advance':['queued']} if name=='legacy' else {})
                if name=='quarter':
                    self.assertEqual(len(retired),1)
                    self.assertEqual(case['tick_state']['pending'], {'advance':['queued']})
                if name=='credit-block':
                    self.assertEqual(len(retired),6)
                    self.assertFalse(case['tick_state']['pending'])
                if name=='credit-probe':
                    self.assertEqual(len(retired),2)
                    self.assertFalse(case['tick_state']['pending'])
                if name=='two-ticks-1':
                    self.assertEqual(case['tick_state']['pending'], {'advance':['queued']})
                    for rr in case['expected_final_rows']['tasks']['rows']:
                        if rr['id'] in {'retire-1','retire-2'}:self.assertNotIn('cleanup',rr['data'])
                if name=='two-ticks-2':
                    self.assertEqual(visits[0],'running')
                    self.assertLess(visits.index('queued'),visits.index('retire-1'))
                    self.assertLess(visits.index('running',1),visits.index('retire-1'))
                    calls=[(e['method'],e['args'][0] if e['args'] else None) for e in case['script'] if e['adapter']=='cma']
                    self.assertLess(calls.index(('response','resp_running')),calls.index(('retire','agt_retire_1')))

    def test_uncertain_stop_uses_python_transport_recovery_record(self):
        case=next(c for c in candidates() if c['id']=='collection-slot-uncertain-stop')
        expected=row(case)['data']['cleanup']
        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            tasks=Tasks(Path(directory)/'state.sqlite3',clock=lambda:case['now'])
            stack.callback(tasks.close)
            runner.load(tasks,case['initial_rows'])
            original=tasks.get(case['task_id']);original['data'].pop('cleanup')
            ledger=SimpleNamespace(tasks=tasks,save=lambda:None)
            self.assertTrue(control.recover_cleanup_transport_exception(ledger,original,TimeoutError('stop response lost'),case['config']))
            self.assertEqual(tasks.get(case['task_id'])['data']['cleanup'],expected)
        self.assertNotIn('agent_id',expected)
        self.assertTrue(capture(case)['expected_result'])

    def test_python_first_cases(self):
        for case in candidates():
            with self.subTest(case=case['id']):
                stored=json.loads((ROOT/'scenarios/cases'/(case['id']+'.json')).read_text())
                self.assertEqual(capture(case),stored)
                if case['id'] == 'collection-firstcontact-previous-current':
                    task = stored['expected_final_rows']['tasks']['rows'][0]
                    self.assertEqual(task['state'], 'awaiting-review')
                    self.assertEqual(task['request'], row(case)['request'])

if __name__=='__main__':
    if sys.argv[1:]==['--extract']:extract()
    else:unittest.main()
