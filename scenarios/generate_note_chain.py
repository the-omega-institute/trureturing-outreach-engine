import base64, copy, json, sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT / 'managed/tests'),str(ROOT)]
from managed import note_chain as n, pre_reviewed as p, control
from managed.queue import digest
import test_note_chain as test
x=test.NoteChainTests();x.setUp();x.ledger.tasks.clock=lambda:2_000_000_000.0
try:
 row=x.setup_chain()
 request=x.request
 def synthetic_request(*args, **kwargs):
  value=request(*args, **kwargs);value['snapshot']['engine_revision']='a'*40
  return value
 x.request=synthetic_request
 baseline=x.request(row)
 pdf=next(a for a in row['data']['result']['artifacts'] if a['role']=='note-pdf')
 source=next(a for a in row['data']['result']['artifacts'] if a['role']=='source-archive')
 package=dict(metadata=x.metadata,pdf=pdf,source=source)
 baseline['observation']['validated_package']=digest(package)
 ev=next(a for a in row['data']['result']['artifacts'] if a['name']=='evidence.md')
 prior={**p.prior_section(x.remote.files[ev['release_tag'],ev['name']].decode()),'task_id':row['id'],'result_hash':digest(row['data']['result']),'evidence':ev}
 choices={**x.table['short_note_publication'],'source_file':source['name'],'collection_previous_version':None}
 envelope=p.select({**row,'kind':'mathesis'},x.folder,choices,'secret',metadata=x.metadata,prior_work=prior)
 m=envelope['metadata']
 request_hash=digest(dict(metadata=m,files={kind:{key:envelope[kind][key] for key in ('name','sha256')} for kind in ('pdf','source')}))
 key='mathesis-collection:'+digest([m['producer'],m['work_id'],m['version']])
 claim=dict(schema=n.SCHEMA,result_hash=digest(row['data']['result']),workflow_hash=row['request']['workflow_hash'],phase='reserved',request_hash=request_hash)
 reserved=copy.deepcopy(baseline)
 reserved['snapshot']['rows'][0]['data'].update(note_chain=claim,mathesis_delivery=dict(phase='pending',envelope=envelope,request_hash=request_hash))
 reserved['snapshot']['reservations'][key]=dict(request_hash=request_hash,task_id=row['id'])
 receipt=dict(schema='mathesis.pre-reviewed-receipt.v1',status='collected',work_id='alpha',version=1,public_path='/papers/alpha?version=1',**{kind+'_sha256':envelope[kind]['sha256'] for kind in ('pdf','source')})
 cases=[]
 def add(name,request,expected): cases.append(dict(id=name,input=copy.deepcopy(request),expected=expected))
 def expect(effect=None,edits=None,reason=None):
  v={'effect':effect,'states':edits or []}
  if reason is not None:v['reason']=reason
  return v
 add('reserve-exact-passed-files',baseline,expect(edits=[row['state']],reason='reserved'))
 disabled=copy.deepcopy(baseline);disabled['snapshot']['config'].pop('note_chain')
 add('absent-toggle-byte-identical',disabled,expect(reason='disabled'))
 missing=copy.deepcopy(baseline);missing['resources']={}
 add('download-immutable-files',missing,expect('download'))
 validate=copy.deepcopy(baseline);validate['observation']={}
 add('validate-exact-package',validate,expect('validate-package'))
 add('no-save-no-post',reserved,expect('save'))
 saved=copy.deepcopy(reserved);saved['saved']=dict(snapshot_hash=digest(saved['snapshot']),generation=2,sha256='1'*64)
 stale=copy.deepcopy(saved);stale['saved']['snapshot_hash']='0'*64
 add('stale-save-acknowledgement',stale,expect('save'))
 add('saved-original-post',saved,expect('post'))
 replay=copy.deepcopy(saved)
 unrelated=copy.deepcopy(row);unrelated.update(id='unrelated-unsaved',kind='daily',state='queued',data={});unrelated['request']['inputs']={}
 replay['snapshot']['rows'].append(unrelated)
 add('lost-post-unsaved-ledger-needs-own-save',replay,expect('save'))
 replay['saved']['snapshot_hash']=digest(replay['snapshot']);replay['saved']['generation']=3
 add('lost-post-replay-identical',replay,expect('post'))
 observed=copy.deepcopy(reserved);observed['observation']['receipt']=receipt
 add('record-original-receipt',observed,expect(edits=[row['state']],reason='receipt recorded'))
 readback=copy.deepcopy(reserved);data=readback['snapshot']['rows'][0]['data'];data['mathesis_delivery']['receipt']=receipt;data['note_chain']['phase']='readback'
 add('lost-readback-retains-receipt',readback,expect('readback'))
 paper={'id':'alpha','revision':'1','previous_version':None,**m['paper'],**{kind:{'url':f'/api/v1/collected-papers/alpha/files/{kind}?version=1'} for kind in ('pdf','source')}}
 observed=copy.deepcopy(readback);observed['observation']['paper']=paper
 for kind in ('pdf','source'):observed['resources']['public:'+kind]=baseline['resources'][digest(envelope[kind])]
 add('public-byte-readback-completes',observed,expect(edits=[row['state']],reason='delivered'))
 delivered=copy.deepcopy(readback);delivered['snapshot']['rows'][0]['data']['note_chain']['phase']='delivered';delivered['snapshot']['rows'][0]['data']['mathesis_delivery']['phase']='delivered'
 delivered['saved']=dict(snapshot_hash=digest(delivered['snapshot']),generation=4,sha256='1'*64)
 add('delivered-queues-public-reading-link',delivered,expect('queue-public-link'))
 linked=copy.deepcopy(delivered);linked['observation']['public_link']={'phase':'queued','request':'request-synthetic-link.json','revision':1}
 add('reading-link-receipt-recorded',linked,expect(edits=[row['state']],reason='delivered'))
 bad=copy.deepcopy(observed);bad['resources']['public:source']=base64.b64encode(b'changed').decode()
 add('public-byte-conflict-held',bad,expect(reason='Public bytes differ from exact PASS'))
 conflict=copy.deepcopy(reserved);conflict['observation']['post_http_status']=409
 add('post-conflict-durable-hold',conflict,expect(edits=[row['state']],reason='Mathesis version conflict held'))
 held=copy.deepcopy(reserved);held['snapshot']['rows'][0]['data']['note_chain']['phase']='conflict'
 add('conflict-never-reposted',held,expect(reason='version conflict held'))
 for name,change,reason in [
  ('review-binding',lambda r:r['snapshot']['rows'][0]['data']['review']['binding'].update(result_hash='0'*64),'Short note requires its exact final PASS binding'),
  ('signature',lambda r:r['snapshot']['rows'][0]['data']['review'].update(signature='0'*64),'Invalid signed review: review signature failed'),
  ('draft',lambda r:r['snapshot']['rows'][0]['request']['inputs'].update(note_round='draft'),'Short note requires its exact final PASS binding'),
  ('archive-only',lambda r:r['snapshot']['rows'][0]['data'].update(hold_kind='archive-only'),'Archive-only, trivial or incomplete closure blocks the note chain'),
  ('deliver-mode',lambda r:r['snapshot']['config']['mathesis'].update(mode='prepare'),'Mathesis delivery is inactive'),
  ('paused',lambda r:r['snapshot']['config'].update(paused=True),'Mathesis delivery is inactive'),
  ('authorship',lambda r:r['snapshot']['tables']['decisions']['short_note_publication'].update(independent_authors=['Other Author']),'joint work needs its own publication decision'),
  ('standing',lambda r:r['snapshot']['tables']['decisions']['short_note_publication'].update(enabled=False),'No standing publication authorization'),
  ('table-hold',lambda r:r['snapshot']['tables']['decisions']['holds'].append(dict(problem_ids=['problem-alpha'],decision='HOLD')),'held in tables/decisions.json'),
 ]:
  req=copy.deepcopy(baseline);change(req);add('gate-'+name,req,expect(reason=reason))
 # Remove prior evidence, recomputing exact signed PASS and descriptor references.
 def resign(req):
  r=req['snapshot']['rows'][0];review=r['data']['review'];review['binding']['result_hash']=digest(r['data']['result']);review.pop('signature');r['data']['review']=control.sign_review(review,'secret')
 for name,modify in [('trivial',lambda r:r['data']['result']['value_assessment'].update(verdict='trivial')),('closure',lambda r:r['data']['result'].pop('formalization_gaps'))]:
  req=copy.deepcopy(baseline);modify(req['snapshot']['rows'][0]);resign(req)
  add('gate-'+name,req,expect(reason='Archive-only, trivial or incomplete closure blocks the note chain'))
 req=copy.deepcopy(baseline);req['snapshot']['rows'][0]['data']['result']['artifacts'].remove(ev);resign(req)
 add('prior-evidence-required',req,expect(reason='Explicit first-known/prior-exists prior-work evidence required'))
 # Prior evidence must be exact, explicit, and independently PASS-bound.
 for verdict,oracle,reference,ok in [('prior-exists',True,True,True),('unclear',True,True,False),('first-known',False,True,False),('first-known',True,False,False)]:
  req=copy.deepcopy(baseline)
  text='## Prior-work check\nVerdict: '+verdict+'\n'+('Oracle GPT Pro ' if oracle else 'Direct search ')+('response reference: test:oracle' if reference else '')+'\n'
  raw=text.encode()
  import hashlib
  changed={**ev,'sha256':hashlib.sha256(raw).hexdigest(),'bytes':len(raw)}
  artifacts=req['snapshot']['rows'][0]['data']['result']['artifacts'];artifacts[artifacts.index(ev)]=changed
  req['resources'].pop(digest(ev));req['resources'][digest(changed)]=base64.b64encode(raw).decode();resign(req)
  add('prior-'+verdict+'-'+str(oracle)+'-'+str(reference),req,expect(edits=[row['state']],reason='reserved') if ok else expect(reason='Explicit first-known/prior-exists prior-work evidence required'))
 req=copy.deepcopy(baseline);req['snapshot']['tables']['contacts']['contacts']=[dict(id=row['owner'],name='Synthetic Owner Line',email='owner@example.invalid',owner_controlled=True)]
 add('owner-controlled-line',req,expect(reason='Owner-controlled line: register incoming facts only; preserve user work'))
 req=copy.deepcopy(baseline);req['snapshot']['rows'][0]['data']['result']['joint_work']=True;resign(req)
 add('joint-work',req,expect(reason='joint work needs its own publication decision'))
 req=copy.deepcopy(baseline);req['snapshot']['rows'][0]['request']['inputs']['pipeline']=dict(scenario=3,result_id='missing-result',source_identity='missing')
 add('source-changed',req,expect(reason='Upstream result is no longer resolved at the current snapshot'))
 req=copy.deepcopy(baseline);req['snapshot']['rows'][0]['data']['mathesis_delivery']={'phase':'pending'}
 add('existing-selection-precedence',req,expect(reason='Existing selection takes precedence'))
 req=copy.deepcopy(baseline);a=req['snapshot']['rows'][0]['data']['result']['artifacts'][0];a['sha256']=a['sha256'].upper();resign(req)
 add('lowercase-hash-required',req,expect(reason='Invalid immutable reviewed artifact descriptor'))
 req=copy.deepcopy(baseline);a=req['snapshot']['rows'][0]['data']['result']['artifacts'][0];old_descriptor=copy.deepcopy(a);a['bytes']+=1;req['resources'][digest(a)]=req['resources'].pop(digest(old_descriptor));resign(req)
 add('artifact-size-exact',req,expect(reason='Artifact differs from exact PASS bytes'))
 req=copy.deepcopy(baseline)
 manifest=next(a for a in row['data']['result']['artifacts'] if a['name']=='note-v1.json')
 raw=json.loads(base64.b64decode(req['resources'].pop(digest(manifest))))
 raw['metadata']['evidence_url']='https://github.com/example/proof/blob/main/Note.lean'
 encoded=json.dumps(raw,sort_keys=True,separators=(',',':')).encode()
 changed={**manifest,'sha256':hashlib.sha256(encoded).hexdigest(),'bytes':len(encoded)}
 artifacts=req['snapshot']['rows'][0]['data']['result']['artifacts'];artifacts[artifacts.index(manifest)]=changed
 req['resources'][digest(changed)]=base64.b64encode(encoded).decode();resign(req)
 req['observation']['validated_package']=digest({**package,'metadata':raw['metadata']})
 add('unpinned-lean-held',req,expect(reason='Lean evidence requires a pinned public GitHub source reference'))
 # HOLD family lifted only by explicit operator supersession.
 for superseded in (False,True):
  req=copy.deepcopy(baseline);heldrow=copy.deepcopy(row);heldrow['id']='held-family';heldrow['request']['inputs']['result_id']='problem-alpha';heldrow['data']['review']['verdict']='HOLD';req['snapshot']['rows'].append(heldrow)
  req['snapshot']['rows'][0]['request']['inputs']['result_id']='problem-alpha'
  if superseded:req['snapshot']['tables']['decisions']['holds'].append(dict(task_id='held-family',decision='SUPERSEDED',successor='note-1'))
  add('family-'+('superseded' if superseded else 'hold'),req,expect(edits=[row['state']],reason='reserved') if superseded else expect(reason='task or source note is held'))
 # No coverage or input link exists yet: only downloaded metadata can find
 # this family. Both the Python bridge and Rust CLI must re-scope before claim.
 for name,joint,note_id in [('metadata-family-hold',False,False),('metadata-family-joint',True,False),('metadata-note-id-joint',True,True)]:
  req=copy.deepcopy(baseline);family=copy.deepcopy(row);family.update(id='metadata-family',state='held')
  family['request']['id']=family['id']
  if note_id:family['data']['publication_loop']={'note_id':'alpha'}
  else:family['request']['inputs']['result_id']='problem-alpha'
  if joint:family['data']['joint_work']=True
  else:family['data']['review']['verdict']='HOLD'
  req['snapshot']['rows'].append(family)
  add(name,req,{**expect(reason='joint work needs its own publication decision' if joint else 'task or source note is held'),'rescope':True})
 # Legacy ownership is decided from original handles, even uncertain creation.
 for started in (False,True):
  req=copy.deepcopy(baseline);child=copy.deepcopy(row);child.update(id='legacy-child',kind='mathesis',state='queued',data={'create_key':'original'} if started else {})
  child['request'].update(id=child['id'],kind='mathesis',inputs={'note_sources':[{'task_id':'note-1','result_hash':digest(row['data']['result'])}]})
  req['snapshot']['rows'].append(child)
  add('legacy-'+('uncertain' if started else 'unstarted'),req,expect(reason='Legacy executor retains its original handles') if started else expect(edits=[row['state'],'superseded'],reason='reserved'))
 late=copy.deepcopy(saved);late['snapshot']['rows'].append(copy.deepcopy(cases[-1]['input']['snapshot']['rows'][-1]))
 late['snapshot']['rows'][-1]['data']={}
 add('late-child-after-claim',late,expect(edits=['superseded'],reason='late legacy child superseded'))
 merged=copy.deepcopy(saved);merged['snapshot']['rows'][0]['request']['inputs']['sent_revision_result_id']='problem-alpha'
 merged['saved']['snapshot_hash']=digest(merged['snapshot'])
 add('claimed-consolidated-revision-replays-directly',merged,expect('post'))
 stale_version=copy.deepcopy(saved)
 reply=copy.deepcopy(row);reply.update(id='sent-after-claim',kind='reply',state='verified')
 packet={'problem_ids':['problem-alpha'],'attachments':[{'name':'note.pdf','content_b64':base64.b64encode(b'%PDF-new-sent-revision').decode()}]}
 reply['request']['inputs']={};reply['data']={'packet_override':packet,'sent_receipt':{'remote_id':'synthetic-sent','evidence_ref':'test:sent','content_hash':digest(packet),'at':'2026-12-03T00:00:00Z'}}
 stale_version['snapshot']['rows'].append(reply)
 add('revision-sent-after-claim',stale_version,expect(reason='Sent note revision for problem-alpha requires a handoff-ready merged short note'))
 changed_claim=copy.deepcopy(saved);changed_claim['snapshot']['rows'][0]['request']['workflow_hash']='0'*64
 add('changed-claim-releases-current-workflow',changed_claim,expect(edits=[row['state']],reason='Claim hashes changed; current version belongs to the normal path; retain original intent'))
 # Conflicting reservation cannot acquire a second executor.
 req=copy.deepcopy(baseline);req['snapshot']['reservations'][key]={'request_hash':'0'*64,'task_id':'other'}
 add('version-reservation-conflict',req,expect(reason='Collection version has a conflicting reservation'))
 # Collected predecessor uses receipt version, never arithmetic revision-1.
 newrow=x.setup_chain('note-3',metadata={**x.metadata,'revision':3})
 newreq=x.request(newrow)
 newreq['snapshot']['rows']=[newrow]
 newmeta={**x.metadata,'revision':3}
 newpdf=next(a for a in newrow['data']['result']['artifacts'] if a['role']=='note-pdf')
 newsource=next(a for a in newrow['data']['result']['artifacts'] if a['role']=='source-archive')
 newreq['observation']['validated_package']=digest(dict(metadata=newmeta,pdf=newpdf,source=newsource))
 for is_delivered in (False,True):
  req=copy.deepcopy(newreq)
  old=copy.deepcopy(row);old.update(id='old-collection',kind='mathesis',state='verified',data={'mathesis_delivery':dict(phase='delivered' if is_delivered else 'pending',envelope=envelope,receipt=receipt)})
  old['request']['inputs']={};req['snapshot']['rows'].append(old)
  add('predecessor-'+('collected' if is_delivered else 'pending'),req,expect(edits=[newrow['state']],reason='reserved') if is_delivered else expect(reason='Pending collected version must finish first'))
 req=copy.deepcopy(baseline);old=copy.deepcopy(row);old.update(id='historical',kind='mathesis',data={'mathesis_delivery':dict(phase='delivered',envelope=envelope,receipt=receipt)});old['request']['inputs']={};req['snapshot']['rows'].append(old)
 add('historical-no-redelivery',req,expect(reason='Collection version already selected; never redeliver'))
 req=copy.deepcopy(newreq);old=copy.deepcopy(row);old.update(id='pending-legacy-manuscript',kind='mathesis',data={'mathesis_delivery':{'phase':'pending','envelope':{'metadata':{'schema':'mathesis.manuscript-delivery.v1','work_id':'alpha','version':'1'}}}});old['request']['inputs']={};req['snapshot']['rows'].append(old)
 add('cutover-pending-legacy-predecessor',req,expect(reason='Pending legacy version must finish first'))
 req=copy.deepcopy(newreq);parent=copy.deepcopy(row);parent['data']['publication_loop']={'note_id':'alpha'}
 child=copy.deepcopy(row);child.update(id='previous-packaging',kind='mathesis',state='queued',data={'create_key':'original-uncertain'})
 child['request']['inputs']={'note_sources':[{'task_id':row['id'],'result_hash':digest(row['data']['result'])}]}
 req['snapshot']['rows'].extend([parent,child])
 add('cutover-pending-packaging-before-selection',req,expect(reason='Pending legacy predecessor must finish first'))
 # Full exact envelope assertions come from the existing Python collection builder.
 for case in cases:
  if case['expected'].get('effect')=='post':case['expected']['envelope']='python-selection'
  if case['id']=='reserve-exact-passed-files':case['expected']['envelope']='python-selection'
 # Shadow and blocked-cache contracts are authored in Python first.
 from note_chain_cases import blocked_record
 shadow=copy.deepcopy(baseline);shadow['snapshot']['config']['note_chain']['mathesis']='shadow'
 add('shadow-exact-envelope',shadow,{**expect(reason='would-deliver'), 'shadow':'would-deliver', 'envelope':'python-selection'})
 for source_id in ('legacy-unstarted', 'saved-original-post', 'delivered-queues-public-reading-link'):
  req=copy.deepcopy(next(c['input'] for c in cases if c['id']==source_id));req['snapshot']['config']['note_chain']['mathesis']='shadow'
  claimed=source_id!='legacy-unstarted'
  add('shadow-'+source_id,req,{**expect(reason='claimed' if claimed else 'would-deliver'),
      'shadow':'claimed' if claimed else 'would-deliver', **({} if claimed else {'envelope':'python-selection'})})
 req=copy.deepcopy(shadow);req['resources']={}
 add('shadow-downloads-exact-bytes',req,expect('download'))
 req=copy.deepcopy(shadow);req['observation']={}
 add('shadow-validates-exact-package',req,expect('validate-package'))
 req=copy.deepcopy(shadow);req['observation']['rejected_package']=digest(package)
 add('shadow-privacy-refused',req,{**expect(reason='Reviewed package failed scientific-only/privacy validation'), 'shadow':'refused','blocked':True})
 for original in list(cases):
  if original['id'].startswith('gate-') or original['id'] in ('joint-work','owner-controlled-line','prior-evidence-required'):
   req=copy.deepcopy(original['input']);req['snapshot']['config']['note_chain']['mathesis']='shadow'
   add('shadow-'+original['id'],req,{**original['expected'],'shadow':'refused','blocked':True})
 blocked=copy.deepcopy(baseline)
 blocked['snapshot']['tables']['decisions']['short_note_publication']['enabled']=False
 blocked['snapshot']['blocked']={row['id']:blocked_record(blocked,'No standing publication authorization')}
 blocked['resources']={}
 add('blocked-unchanged-skips-all-io',blocked,{**expect(reason='blocked unchanged'),'blocked':False})
 for label,change in [
  ('decision', lambda r:r['snapshot']['tables']['decisions']['short_note_publication'].update(enabled=True)),
  ('hold', lambda r:r['snapshot']['tables']['decisions']['holds'].append({'decision':'HOLD','problem_ids':['problem-alpha']})),
  ('review', lambda r:r['snapshot']['rows'][0]['data']['review'].update(reason='Changed synthetic review')),
  ('workflow', lambda r:r['snapshot']['rows'][0]['request'].update(workflow_hash='f'*64)),
  ('result', lambda r:r['snapshot']['rows'][0]['data']['result'].update(report='Changed exact result')),
  ('joint-work', lambda r:r['snapshot']['rows'][0]['data'].update(joint_work=True)),
  ('mode', lambda r:r['snapshot']['config']['mathesis'].update(mode='prepare')),
  ('engine-revision', lambda r:r['snapshot'].update(engine_revision='b'*40)),
  ('owner', lambda r:r['snapshot']['tables']['contacts']['contacts'].append({'id':row['owner'],'email':'owner@example.invalid','name':'Synthetic Owner','owner_controlled':True})),
  ('policy', lambda r:r['snapshot']['tables']['author_policy'].update(locked_statement_without_lean='Changed policy')),
  ('related-row', lambda r:r['snapshot']['rows'].append({**copy.deepcopy(row),'id':'related-note','data':{'review':{'verdict':'HOLD'}}})),
 ]:
  req=copy.deepcopy(blocked);change(req)
  # An input change must leave the cache. Some gates refuse before download.
  expected=expect('download') if label=='decision' else expect()
  expected['blocked']=label!='decision'
  add('blocked-changed-'+label,req,expected)
 prior_blocked=copy.deepcopy(next(c['input'] for c in cases if c['id']=='prior-evidence-required'))
 prior_blocked['snapshot']['blocked']={row['id']:blocked_record(prior_blocked,'Explicit first-known/prior-exists prior-work evidence required')}
 prior_blocked['resources']={}
 add('blocked-prior-unchanged',prior_blocked,{**expect(reason='blocked unchanged'),'blocked':False})
 req=copy.deepcopy(baseline);req['snapshot']['blocked']=prior_blocked['snapshot']['blocked']
 add('blocked-prior-corrected-review',req,expect(edits=[row['state']],reason='reserved'))
 revision_only=copy.deepcopy(blocked);revision_only['snapshot']['rows'][0]['revision']+=1
 add('blocked-revision-only-is-unchanged',revision_only,{**expect(reason='blocked unchanged'),'blocked':False})
 unavailable=copy.deepcopy(shadow);unavailable['observation']['unavailable']=True
 add('shadow-observation-failure-is-retryable',unavailable,{**expect(reason='Observation unavailable'),'blocked':False,'shadow':'refused'})
 enabled_after_shadow=copy.deepcopy(shadow);enabled_after_shadow['snapshot']['config']['note_chain']['mathesis']=True
 add('shadow-to-enabled-reserves',enabled_after_shadow,expect(edits=[row['state']],reason='reserved'))
 # Sparse paths preserve explicit deletion and list append semantics. The
 # common exact-PASS snapshot and bytes are committed once, not in every case.
 def delta(before,after,path=()):
  if type(before) is type(after) and isinstance(before,dict):
   return ([{'path':[*path,k],'remove':True} for k in sorted(before.keys()-after.keys())]
           + [op for k in after for op in (delta(before[k],after[k],(*path,k)) if k in before else [{'path':[*path,k],'value':after[k]}])])
  if isinstance(before,list) and isinstance(after,list):
   return ([op for i in range(min(len(before),len(after))) for op in delta(before[i],after[i],(*path,i))]
           + [{'path':[*path,i],'remove':True} for i in range(len(before)-1,len(after)-1,-1)]
           + [{'path':[*path,i],'value':after[i]} for i in range(len(before),len(after))])
  return [] if before==after else [{'path':list(path),'value':after}]
 variants={'reserved':reserved,'saved':saved,'readback':readback,'delivered':delivered}
 compact={'schema':'outreach.note-chain-scenarios.v2','base':baseline,'variants':{},'cases':[],
          'bridge_sequences':['test_lost_post_and_readback_replay_original_selection',
              'test_sent_revision_after_claim_blocks_every_post_attempt',
              'test_multiple_rows_use_scoped_snapshots_and_skip_inert_rows_without_noise',
              'test_metadata_only_held_family_is_rescoped_before_claim',
              'test_metadata_only_joint_family_is_rescoped_before_claim',
              'test_failed_metadata_rescope_never_claims_or_posts',
              'test_same_tick_versions_wait_for_the_actual_predecessor',
              'test_late_legacy_child_is_superseded_before_replay_and_after_delivery',
              'test_link_queue_lost_response_retries_without_post_or_readback',
              'test_blocked_cache_skips_download_rescope_and_duplicate_errors',
              'test_metadata_only_refusal_cache_retains_scope_until_hold_changes',
              'test_privacy_refusal_is_cached_and_shadow_has_one_safe_line',
              'test_shadow_has_no_effects_or_task_edits_and_enable_claims_normally',
              'test_cache_records_wait_for_end_of_tick_save_and_status_retains_refusals',
              'test_shadow_cache_skips_downloads_and_unrelated_rows_and_config',
              'test_code_revision_invalidates_refusal_and_shadow_success_caches',
              'test_true_to_shadow_reports_in_flight_handles_and_only_counts_completed_rows',
              'test_shadow_budget_defers_every_unfinished_candidate_and_reconcile_gets_its_slice',
              'test_native_and_artifact_timeouts_use_remaining_allowance',
              'test_policy_latency_consumes_allowance_and_timeout_restores_tick',
              'test_shadow_mixed_task_ids_remain_distinct_on_refusal_failure_and_deferral',
              'test_private_artifact_is_capped_valid_json_and_counts_omissions'],
          'tick_sequences':['test_shadow_overrun_does_not_spend_reconcile_slice_in_same_tick'],
          'reducer_sequences':['lost-post-receipt-readback-reading-link','blocked-input-changes','shadow-to-enabled',
              'true-to-shadow-claimed','engine-revision-invalidation','scoped-cache-unrelated-inputs',
              'aggregate-private-artifact-bound','shadow-deferral-preserves-legacy']}
 available={'base':baseline}
 def smallest(value):
  choices=[(key,delta(base,value)) for key,base in available.items()]
  return min(choices,key=lambda item:len(json.dumps(item[1])))
 for name,value in variants.items():
  base,changes=smallest(value);compact['variants'][name]=dict(base=base,patch=changes);available[name]=value
 for case in cases:
  base,changes=smallest(case['input'])
  compact['cases'].append(dict(id=case['id'],base=base,patch=changes,expected=case['expected']))
 (ROOT / 'scenarios/note-chain.json').write_text(json.dumps(compact,ensure_ascii=True,indent=2)+'\n')
 print(len(cases))
finally:x.doCleanups()
