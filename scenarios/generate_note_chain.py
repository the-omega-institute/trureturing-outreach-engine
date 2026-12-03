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
 add('no-save-no-post',reserved,expect(reason='Await forced saved-snapshot acknowledgement'))
 saved=copy.deepcopy(reserved);saved['saved']=dict(snapshot_hash=digest(saved['snapshot']),generation=2,sha256='1'*64)
 stale=copy.deepcopy(saved);stale['saved']['snapshot_hash']='0'*64
 add('stale-save-acknowledgement',stale,expect(reason='Await forced saved-snapshot acknowledgement'))
 add('saved-original-post',saved,expect('post'))
 add('lost-post-replay-identical',saved,expect('post'))
 observed=copy.deepcopy(reserved);observed['observation']['receipt']=receipt
 add('record-original-receipt',observed,expect(edits=[row['state']],reason='receipt recorded'))
 readback=copy.deepcopy(reserved);data=readback['snapshot']['rows'][0]['data'];data['mathesis_delivery']['receipt']=receipt;data['note_chain']['phase']='readback'
 add('lost-readback-retains-receipt',readback,expect('readback'))
 paper={'id':'alpha','revision':'1','previous_version':None,**m['paper'],**{kind:{'url':f'/api/v1/collected-papers/alpha/files/{kind}?version=1'} for kind in ('pdf','source')}}
 observed=copy.deepcopy(readback);observed['observation']['paper']=paper
 for kind in ('pdf','source'):observed['resources']['public:'+kind]=baseline['resources'][digest(envelope[kind])]
 add('public-byte-readback-completes',observed,expect(edits=[row['state']],reason='delivered'))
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
 # Legacy ownership is decided from original handles, even uncertain creation.
 for started in (False,True):
  req=copy.deepcopy(baseline);child=copy.deepcopy(row);child.update(id='legacy-child',kind='mathesis',state='queued',data={'create_key':'original'} if started else {})
  child['request'].update(id=child['id'],kind='mathesis',inputs={'note_sources':[{'task_id':'note-1','result_hash':digest(row['data']['result'])}]})
  req['snapshot']['rows'].append(child)
  add('legacy-'+('uncertain' if started else 'unstarted'),req,expect(reason='Legacy executor retains its original handles') if started else expect(edits=[row['state'],'superseded'],reason='reserved'))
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
 for delivered in (False,True):
  req=copy.deepcopy(newreq)
  old=copy.deepcopy(row);old.update(id='old-collection',kind='mathesis',state='verified',data={'mathesis_delivery':dict(phase='delivered' if delivered else 'pending',envelope=envelope,receipt=receipt)})
  old['request']['inputs']={};req['snapshot']['rows'].append(old)
  add('predecessor-'+('collected' if delivered else 'pending'),req,expect(edits=[newrow['state']],reason='reserved') if delivered else expect(reason='Pending collected version must finish first'))
 req=copy.deepcopy(baseline);old=copy.deepcopy(row);old.update(id='historical',kind='mathesis',data={'mathesis_delivery':dict(phase='delivered',envelope=envelope,receipt=receipt)});old['request']['inputs']={};req['snapshot']['rows'].append(old)
 add('historical-no-redelivery',req,expect(reason='Collection version already selected; never redeliver'))
 # Full exact envelope assertions come from the existing Python collection builder.
 for case in cases:
  if case['expected'].get('effect')=='post':case['expected']['envelope']=envelope
  if case['id']=='reserve-exact-passed-files':case['expected']['envelope']=envelope
 (ROOT / 'scenarios/note-chain.json').write_text(json.dumps(cases,ensure_ascii=True,indent=2)+'\n')
 print(len(cases))
finally:x.doCleanups()
