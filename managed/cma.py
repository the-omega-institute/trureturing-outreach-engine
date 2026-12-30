"""CMA's deployed REST/lifecycle and Responses v2 contracts, via NyxID.

Tokens stay in the environment or NyxID credential store. A disconnected SSE
stream never implies that a server-owned turn stopped.
"""
from . import recording, sandbox_lifecycle

import json
import base64
import hashlib
import os
from pathlib import Path, PurePosixPath
import selectors
import subprocess
import tempfile
import time
from urllib.request import Request, build_opener, HTTPRedirectHandler
from urllib.error import HTTPError
from urllib.parse import urlencode

from .location import settings
from .tick import (artifact_io_timeout, check_health_command, check_health_io,
                   health_io, health_request, raise_health_timeout)


AGENT_CLEANUP_WAIT_SECONDS=24*3600


def _cleanup_write(request, path, method, body, key, *, agent=None):
    """Keep the original handles if an interrupted sweep cannot return its receipts."""
    health=health_io()
    if health is None:return request(path,method,body,key)
    check_health_io()
    health.write_started=True
    accepted=False
    try:
        result=health_request(request,path,method,body,key)
        accepted=True
        return result
    except Exception as exc:
        if getattr(exc,'code',None) not in (None,408,502,504):
            agent=None  # A definitive refusal needs no uncertain write record.
        raise
    finally:
        if agent is not None:
            health.agent_requests[agent]={'action':'stop' if method=='POST' else 'delete',
                                          'key':key,'accepted':accepted}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise RuntimeError('CMA credentials cannot follow redirects')


class CMARequestError(RuntimeError):
    def __init__(self, status, reason):
        self.code=status
        self.body=reason
        super().__init__('CMA refused request: '+str(reason))


class CMA:
    def __init__(self, base=None, token=None, service='cma', via_service=None):
        self.token=token or os.environ.get('CMA_ACCESS_TOKEN')
        # The direct, documented origin retains admission headers and stable
        # owner custody. The measured NyxID proxy lost those headers and an
        # equivalent keyed reconnect admitted another command. Keep NyxID for
        # credential issuance and the CLI path, but use direct API token custody.
        self.base=(base or os.environ.get('CMA_BASE_URL') or
                   settings('cma')['token_base_url' if self.token else 'proxy_base_url']).rstrip('/')
        if not self.base.startswith('https://'):
            raise ValueError('CMA requires HTTPS')
        self.service=service
        self.via_service=via_service

    def request(self, path, method='GET', body=None, key=None, stream=False):
        if not path.startswith('/api/') or '..' in path:
            raise ValueError('Use the documented CMA API path')
        if method!='GET' and not key:
            raise ValueError('Every CMA write needs its original idempotency key')
        if self.token:
            headers={'Authorization':'Bearer '+self.token,
                     'User-Agent':'trureturing-outreach/managed',
                     'Accept':'text/event-stream' if stream else 'application/json'}
            if key: headers['Idempotency-Key']=key
            data=None
            if body is not None:
                data=json.dumps(body,ensure_ascii=False).encode();headers['Content-Type']='application/json'
            with recording.open('cma', build_opener(NoRedirect()),
                Request(self.base+path,data=data,headers=headers,method=method),
                timeout=artifact_io_timeout(30),
            ) as response:
                if stream:
                    rid=response.headers.get('X-CMA-Response-ID')
                    cid=response.headers.get('X-CMA-Command-ID')
                    if rid:return {'response_id':rid,'command_id':cid}
                    # The deployed proxy may omit the admission headers while
                    # returning response.created on SSE. Observe that durable
                    # event before closing; never submit under a replacement key.
                    deadline=time.monotonic()+25
                    observed=0
                    for line in response:
                        observed+=len(line)
                        if time.monotonic()>deadline or observed>1024*1024:break
                        if not line.startswith(b'data:'):continue
                        try:event=json.loads(line[5:].strip())
                        except ValueError:continue
                        record=event.get('response',{})
                        if event.get('type')=='response.created' and record.get('id'):
                            return {'response_id':record['id'],'command_id':event.get('command_id')}
                    raise RuntimeError('Admission outcome unknown; retain key and original body')
                raw=response.read()
                return json.loads(raw) if raw.strip() else {}
        args=['nyxid','proxy','request',self.service,path.lstrip('/'),'--method',method,'--output','json']
        if self.via_service:args+=['--via-service',self.via_service]
        if key:args+=['--header','Idempotency-Key:'+key]
        with tempfile.TemporaryDirectory() as temp:
            if body is not None:
                p=Path(temp)/'request.json';p.write_text(json.dumps(body,ensure_ascii=False))
                args+=['--data','@'+str(p),'--header','Content-Type:application/json']
            if not stream:
                done=check_health_command(recording.run(
                    args,capture_output=True,text=True,timeout=artifact_io_timeout(35)))
                try:result=json.loads(done.stdout) if done.stdout.strip() else {}
                except ValueError:
                    if not done.returncode:raise
                    result={}
                if isinstance(result,dict) and isinstance(result.get('status'),int) and result['status']>=400:
                    raise CMARequestError(result['status'],result)
                if done.returncode:raise RuntimeError('NyxID CMA request failed; inspect the saved task and original key')
                return result
            process=subprocess.Popen(args+['--stream'],stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
            # Read just the durable admission event. Closing this observer leaves
            # the server-owned turn running; the next tick retrieves its ID.
            captured=b''
            buffer=b'';selector=selectors.DefaultSelector();selector.register(process.stdout,selectors.EVENT_READ)
            deadline=time.monotonic()+25
            try:
                while time.monotonic()<deadline:
                    if not selector.select(timeout=1):
                        if process.poll() is not None:break
                        continue
                    chunk=os.read(process.stdout.fileno(),65536)
                    if not chunk:break
                    captured+=chunk
                    buffer+=chunk
                    while b'\n' in buffer:
                        line,buffer=buffer.split(b'\n',1)
                        if not line.startswith(b'data:'):continue
                        try:event=json.loads(line[5:].strip())
                        except ValueError:continue
                        response=event.get('response',{})
                        if event.get('type')=='response.created' and response.get('id'):
                            return {'response_id':response['id'],'command_id':event.get('command_id')}
                try:refusal=json.loads(captured)
                except ValueError:refusal={}
                if isinstance(refusal,dict) and isinstance(refusal.get('status'),int) and refusal['status']>=400:
                    raise CMARequestError(refusal['status'],refusal)
                raise RuntimeError('Admission outcome unknown; reconnect with the saved request and key')
            finally:
                if recording.enabled():
                    recording.emit({**recording.command_call(args + ['--stream']),
                        'status': process.poll(), 'response_body': captured})
                selector.close()
                process.terminate()
                try:process.wait(timeout=3)
                except subprocess.TimeoutExpired:process.kill();process.wait()

    def discover(self):return self.request('/api/v2')
    def create(self, body, key):return self.request('/api/v1/agents','POST',body,key)
    def operation(self, operation_id):return self.request('/api/v1/agent-lifecycle/'+operation_id)
    def admit(self, agent_id, prompt, key):
        return self.request('/api/v2/responses','POST',
                            {'conversation':agent_id,'input':prompt,'stream':True},key,True)
    def response(self, response_id):return self.request('/api/v2/responses/'+response_id)
    def controls(self, agent_id, response_id):
        return self.request('/api/v2/agents/'+agent_id+'/responses/'+response_id+'/controls')
    def control(self, agent_id, response_id, body, key):
        return self.request('/api/v2/agents/'+agent_id+'/responses/'+response_id+'/controls','POST',body,key)
    def sandbox_of(self,agent_id):
        agent=self.request('/api/v1/agents/'+agent_id)
        sandbox=(agent.get('sandbox') or {}).get('id')
        if not isinstance(sandbox,str) or not sandbox.startswith('sbx_'):
            raise ValueError('Missing original Agent Sandbox identity')
        return sandbox
    def worktree_root(self, agent_id):
        agent=self.request('/api/v1/agents/'+agent_id)
        worktree=PurePosixPath(agent['worktree']['path'])
        # The deployed file API exposes paths relative to /home, not the cwd.
        if not worktree.is_absolute() or '..' in worktree.parts:
            raise ValueError('Invalid Agent worktree')
        return worktree.relative_to('/home')

    def artifact(self, agent_id, relative, size, sha256):
        """Read one selected file below this Agent's actual worktree, with receipts."""
        path=PurePosixPath(relative)
        if (not relative or path.is_absolute() or any(p in {'','.', '..'} for p in relative.split('/'))
                or not 0<size<=30*1024*1024):
            raise ValueError('Invalid Agent artifact path or size')
        root=CMA.worktree_root(self,agent_id)
        query=urlencode({'path':str(root/path),'max_bytes':size})
        try:
            record=self.request('/api/v1/agents/'+agent_id+'/files/content?'+query)
        except HTTPError as exc:
            # Token mode raises urllib errors whose text omits the CMA problem
            # code (file_capacity, file_runtime_not_ready); keep it visible.
            raw=exc.read().decode('utf-8',errors='replace')
            try:problem=json.loads(raw)
            except ValueError:problem={'status':exc.code,'detail':raw[:500]}
            raise CMARequestError(exc.code,problem) from exc
        raw=base64.b64decode(record['content_base64'],validate=True)
        if (record['path']!=str(root/path) or len(raw)!=size or record['size_bytes']!=size
                or hashlib.sha256(raw).hexdigest()!=sha256 or record['sha256']!=sha256):
            raise ValueError('Agent artifact readback mismatch')
        return raw
    retire_wait=0  # seconds to observe stop/delete within one call; the coordinator sets it

    def _await_status(self, agent_id, done, agent=None):
        deadline=time.time()+getattr(self,'retire_wait',0)
        agent=agent or health_request(self.request,'/api/v1/agents/'+agent_id)
        while agent.get('status') not in done and time.time()<deadline:
            time.sleep(artifact_io_timeout(2))
            agent=health_request(self.request,'/api/v1/agents/'+agent_id)
        return agent

    @staticmethod
    def _gone(exc):
        """Whether CMA has already torn down the object we are reconciling."""
        raise_health_timeout(exc)
        code=getattr(exc,'code',None)
        if code==410:return True
        body=getattr(exc,'body',None)
        if body is None and hasattr(exc,'read'):
            try:
                raw=health_request(exc.read)
                if raw:
                    body=raw.decode('utf-8',errors='replace') if isinstance(raw,bytes) else raw
                    try:exc.body=json.loads(body)
                    except (TypeError,ValueError):exc.body=body
            except Exception as error:
                raise_health_timeout(error)
                body=None
        # A NyxID routing 404 is commonly just {"status": 404}; treating that
        # as a deleted Agent would skip the owned-Sandbox reconciliation. CMA's
        # resource responses carry an explicit resource/not-found or gone
        # marker, which is the only safe 404 shape to accept here.
        if code==404:
            body=getattr(exc,'body',body)
            if isinstance(body,dict):
                values=[]
                def visit(value):
                    if isinstance(value,dict):
                        for key,item in value.items():
                            if key not in {'status','http_status'}:values.append(item)
                            visit(item)
                    elif isinstance(value,(list,tuple)):
                        for item in value:visit(item)
                    elif isinstance(value,str):values.append(value)
                visit(body)
                text=' '.join(str(value) for value in values).casefold()
            else:
                text=str(body or '').casefold()
            return any(mark in text for mark in
                       ('agent_not_found','agent not found','agent gone','agent_gone','agent retired',
                        'sandbox_not_found','sandbox not found','sandbox_gone',
                        'sandbox gone','sandbox_retired','sandbox retired',
                        'resource_not_found'))
        text=' '.join(str(value) for value in
                      (getattr(exc,'body',''),exc)).casefold()
        return any(mark in text for mark in
                   ('sandbox_not_found','sandbox not found','sandbox_gone',
                    'sandbox gone','sandbox_retired','sandbox retired',
                    'agent_not_found','agent not found','agent gone','agent_gone','agent retired'))

    @staticmethod
    def _error(action, exc):
        raise_health_timeout(exc)
        body=getattr(exc,'body',None)
        if body is None and hasattr(exc,'read'):
            try:
                raw=health_request(exc.read)
                body=raw.decode('utf-8',errors='replace') if isinstance(raw,bytes) else raw
            except Exception as error:
                raise_health_timeout(error)
                body=None
        if body is None:body=str(exc)
        error={'action':action,'status':getattr(exc,'code',None)}
        if error['status']==409 and action in ('stop','delete'):
            error['agent_not_ready']=sandbox_lifecycle.native(
                'retire-not-ready',error={**error,'error':body})
        if not isinstance(body,str):
            try:body=json.dumps(body,ensure_ascii=False,sort_keys=True)
            except (TypeError,ValueError):body=str(body)
        return {**error,'error':body[:500]}

    @staticmethod
    def _operator_check(agent_id, reason, sandbox_id=None):
        value={'kind':'cma-agent-cleanup','agents':[agent_id],
               'reason':reason[:300]}
        if sandbox_id:value['sandbox_id']=sandbox_id
        return value

    @staticmethod
    def _cleanup_observation(result, now, sandbox_id=None, error=None):
        """Bound lifecycle observations without spending the refusal budget."""
        if error is not None:
            result['observation_error']=CMA._error('get',error)
            code=getattr(error,'code',None)
            if isinstance(code,int) and 400<=code<500 and code not in {408,425,429}:
                result['operator_check']=CMA._operator_check(
                    result['agent_id'],'Agent cleanup observation was refused; verify CMA routing/resource state',sandbox_id)
        if result.get('deleted'):
            result.pop('operator_check',None)
        elif now-result['cleanup_started_at']>=AGENT_CLEANUP_WAIT_SECONDS:
            result['operator_check']=CMA._operator_check(
                result['agent_id'],'Agent cleanup is still pending after 24 hours of observation',sandbox_id)
        return result

    def _retire_agent(self, agent_id, key, agent=None, sandbox_id=None, previous=None, now=None,
                      sandbox_view=None):
        """Delete idle/terminal Agents; stop working Agents before deleting.

        An accepted DELETE owns the next observation, even if CMA still reports
        failed/ready/stopped. Never resubmit it just because that view is stale.
        Checks pause writes but continue GET reconciliation by the original ID.
        """
        previous=previous or {}
        was_gone=previous.get('deleted') and previous.get('gone')
        now=time.time() if now is None else now
        result={field:previous[field] for field in
                ('delete_outcome','delete_requested_at','operator_check',
                 'stop_outcome','stop_key','delete_key') if field in previous}
        result.update(agent_id=agent_id,stopped=False,deleted=False,errors=[],
                      cleanup_started_at=previous.get('cleanup_started_at',now))
        observing=(previous.get('delete_outcome')=='accepted' or bool(previous.get('operator_check')))
        uncertain=previous.get('delete_outcome')=='uncertain'
        pending_stop=previous.get('stop_outcome')
        try:
            # Inventory can be stale or omit an Agent whose DELETE is pending.
            # An individual GET is required to reconcile that original handle.
            # A listing that says ready/stopped would lead straight to DELETE;
            # confirm that with a fresh GET so a stale listing never deletes an
            # Agent that has started working since.
            if (was_gone or observing or uncertain or pending_stop or previous.get('not_ready_pending')
                    or not agent or agent.get('status') in {'ready','stopped'}):
                agent=health_request(self.request,'/api/v1/agents/'+agent_id)
        except Exception as exc:
            if CMA._gone(exc):
                result.update(stopped=True,deleted=True,status='gone',gone=True)
                result.pop('operator_check',None)
                return result
            if not observing:raise
            result['status']=previous.get('status')
            return CMA._cleanup_observation(result,now,sandbox_id,error=exc)
        sandbox_id=sandbox_id or (agent.get('sandbox') or {}).get('id')
        status=agent.get('status')
        result.update(status=status,stopped=status in {'stopped','stopping','deleting','deleted'},
                      deleted=status=='deleted')
        if result['deleted'] or observing or status=='deleting':
            return CMA._cleanup_observation(result,now,sandbox_id)
        if previous.get('not_ready_pending') and status!='ready':
            sid=sandbox_id or previous.get('observation_sandbox_id')
            view=sandbox_view
            if sid and view is None:
                try:view=health_request(self.request,'/api/v1/sandboxes/'+sid)
                except Exception as exc:
                    gone=CMA._gone(exc)
                    if not gone and getattr(exc,'code',None)!=404:raise
                    return sandbox_lifecycle.native('retire-wait-error',result=result,cleanup=previous,
                                                    sandbox=sid,gone=gone,now=now)
            if sandbox_lifecycle.native('retire-wait',agent=agent,sandbox=view):
                result['errors']=previous['errors']
                return CMA._cleanup_observation(result,now,sandbox_id)

        original_status=status
        # Resume an interrupted sweep by its saved handle. Never replay a
        # confirmed stop or send another stop to a possibly deleted Agent.
        if ((pending_stop=='accepted' or uncertain) and
                status not in {'stopped','failed','terminal','completed','cancelled','canceled'}):
            return CMA._cleanup_observation(result,now,sandbox_id)
        # Live CMA refuses DELETE of a ready Agent (409 agent_not_stopped), so an
        # idle Agent is stopped first like a working one (2026-11-25).
        if status not in {'stopped','stopping'} and pending_stop!='accepted' and not uncertain:
            try:
                stopped=_cleanup_write(self.request,'/api/v1/agents/'+agent_id+'/stop','POST',{},
                                       previous.get('stop_key',key+'-stop'),agent=agent_id)
                if pending_stop:result['stop_outcome']='accepted'
                agent=stopped if isinstance(stopped,dict) and stopped.get('status') else None
            except Exception as exc:
                if CMA._gone(exc):
                    result['operator_check']=CMA._operator_check(
                        agent_id,'Sandbox disappeared while stopping the Agent',sandbox_id)
                    return result
                if getattr(exc,'code',None) not in {400,409,422}:raise
                result.pop('stop_outcome',None);result.pop('stop_key',None)
                # CMA cannot stop an already failed/terminal Agent. Its refusal
                # does not invalidate DELETE or consume a cleanup attempt.
                error=CMA._error('stop',exc)
                if error.get('agent_not_ready'):
                    if original_status not in {'failed','terminal','completed','cancelled','canceled'}:
                        result['errors'].append(error)
                        return CMA._cleanup_observation(result,now,sandbox_id)
                else:result['errors'].append(error)
                agent={'status':original_status}
            if original_status not in {'failed','terminal','completed','cancelled','canceled'}:
                try:agent=CMA._await_status(self,agent_id,{'stopped','deleted'},agent)
                except Exception as exc:
                    if CMA._gone(exc):
                        result['operator_check']=CMA._operator_check(
                            agent_id,'Sandbox disappeared while observing the stop',sandbox_id)
                        return result
                    raise
            else:
                agent=agent or {'status':original_status}
        elif status=='stopping' and getattr(self,'retire_wait',0):
            try:agent=CMA._await_status(self,agent_id,{'stopped','deleted'},agent)
            except Exception as exc:
                if CMA._gone(exc):
                    result['operator_check']=CMA._operator_check(
                        agent_id,'Sandbox disappeared while observing the stop',sandbox_id)
                    return result
                raise

        status=agent.get('status')
        result.update(status=status,stopped=status in {'stopped','stopping','deleting','deleted'},
                      deleted=status=='deleted')
        if status not in {'stopped','deleted'} and original_status not in {
                'failed','terminal','completed','cancelled','canceled'}:
            return CMA._cleanup_observation(result,now,sandbox_id)
        if status=='deleted':return CMA._cleanup_observation(result,now,sandbox_id)
        try:
            deleted=_cleanup_write(self.request,'/api/v1/agents/'+agent_id,'DELETE',None,
                                   previous.get('delete_key',key+'-delete'),agent=agent_id)
            agent=deleted if isinstance(deleted,dict) and deleted.get('status') else None
        except Exception as exc:
            if CMA._gone(exc):
                result.update(stopped=True,deleted=True,status='gone',gone=True,delete_outcome='gone')
                result.pop('operator_check',None)
                return result
            if getattr(exc,'code',None) not in {400,409,422}:raise
            result.pop('delete_outcome',None);result.pop('delete_key',None)
            result['errors'].append(CMA._error('delete',exc));return result
        result.update(delete_outcome='accepted',delete_requested_at=now,errors=[])
        try:agent=CMA._await_status(self,agent_id,{'deleted'},agent)
        except Exception as exc:
            if CMA._gone(exc):
                result.update(stopped=True,deleted=True,status='gone',gone=True)
                return CMA._cleanup_observation(result,now,sandbox_id)
            # Persist acceptance even when its immediate readback is unavailable.
            return CMA._cleanup_observation(result,now,sandbox_id,error=exc)
        else:
            result.update(status=agent.get('status'),stopped=True,deleted=agent.get('status')=='deleted')
        return CMA._cleanup_observation(result,now,sandbox_id)

    def retire(self, agent_id, key, owned_sandbox_id=None, *, sweep_owned=False,
                       task_ids=frozenset(), previous=None, now=None):
        try:
            result=CMA._retire_agent(self,agent_id,key,sandbox_id=owned_sandbox_id,previous=previous,now=now)
        except Exception as exc:
            if getattr(exc,'code',None)!=404 or not owned_sandbox_id:raise
            result={'agent_id':agent_id,'stopped':False,'deleted':False,'status':'routing-404','errors':[],
                    'operator_check':CMA._operator_check(
                        agent_id,'Agent GET returned an unclassified 404; verify CMA routing/resource shape',
                        owned_sandbox_id)}
            result=self.retire_sandbox(agent_id,owned_sandbox_id,key,result,
                                      sweep_owned=sweep_owned,task_ids=task_ids,now=now)
        if (owned_sandbox_id and result.get('deleted') and not result.get('operator_check')
                and not result.get('sandbox_gone')):
            # Keep Sandbox retention/deletion evidence across task ticks too.
            prior=dict(previous or {})
            prior.update(result)
            for field in ('operator_check','cleanup_error'):
                if field not in result:prior.pop(field,None)
            result=self.retire_sandbox(agent_id,owned_sandbox_id,key,prior,
                                      sweep_owned=sweep_owned,task_ids=task_ids,now=now)
        result.pop('_agent_deletions',None)
        return result

    @staticmethod
    def _ours(agent, owned_ids, task_ids=None):
        if agent.get('id') in owned_ids:return True
        name=agent.get('name')
        return (isinstance(name,str) and name in {'outreach-'+task_id for task_id in (task_ids or ())})

    def retire_sandbox(self,agent_id,sandbox_id,key,result,dead_ok=False,finished=frozenset(),
                       max_agent_deletions=None, sweep_owned=True, task_ids=None, now=None):
        now=time.time() if now is None else now
        result=dict(result or {})
        try:sandbox=health_request(self.request,'/api/v1/sandboxes/'+sandbox_id)
        except Exception as exc:
            if CMA._gone(exc):
                result.update(sandbox_id=sandbox_id,sandbox_retired=True,
                              operator_check={'kind':'cma-sandbox-cleanup','sandbox_id':sandbox_id,
                                              'reason':'Sandbox is already gone; verify its Agents manually'})
                return result
            raise
        retired=sandbox.get('status')=='retired'
        if result.get('require_retire_action') and not retired:
            from .sandbox_lifecycle import native
            if not native('retire-allowed',sandbox=sandbox):
                return {**result,'sandbox_id':sandbox_id,'sandbox_retired':False,
                        'reason':'CMA lifecycle does not advertise retire'}
        unresolved=any(not a.get('deleted') for a in result.get('agent_cleanup',[]))
        if retired and not unresolved:return {**result,'sandbox_id':sandbox_id,'sandbox_retired':True}
        query={'sandbox':sandbox_id,'limit':100}
        # CMA may stop listing a retired Sandbox before its checked Agent
        # handles disappear. Those saved handles still require individual GETs.
        agents={'items':[]} if retired else health_request(self.request,'/api/v1/agents?'+urlencode(query))
        items=list(agents['items'])
        # A dead pool Sandbox accumulates hundreds of Agents; read every page
        # (bounded) instead of retaining it forever on the first cursor.
        for _ in range(20 if dead_ok else 0):
            if not agents.get('next'):break
            agents=health_request(self.request,'/api/v1/agents?'+urlencode({**query,'cursor':agents['next']}))
            items+=agents['items']
        owned_ids=set(finished)
        if agent_id:owned_ids.add(agent_id)
        previous_checks=result.get('operator_check') or {}
        checked=set(previous_checks.get('agents',[])) if isinstance(previous_checks,dict) else set()
        preserve_check=result.get('status')=='routing-404'
        if sweep_owned:
            owned=[a for a in items if CMA._ours(a,owned_ids,task_ids)]
        else:
            owned=[a for a in items if a.get('id') in owned_ids]
        outcomes_by_id={item.get('agent_id'):item for item in result.get('agent_cleanup',[])
                        if isinstance(item,dict) and item.get('agent_id')}
        # A list omission is insufficient proof of deletion. Continue observing
        # accepted and checked handles even when they fall out of inventory.
        listed={a.get('id') for a in owned}
        for aid,prior in outcomes_by_id.items():
            if aid not in listed and not prior.get('deleted') and (
                    prior.get('delete_outcome') in {'accepted','uncertain'} or prior.get('stop_outcome') or
                    prior.get('not_ready_pending') or
                    prior.get('operator_check') or aid in checked):
                owned.append({'id':aid,'status':prior.get('status')})
        pending=[];checks=[];processed=0;processed_ids=set()
        result.pop('operator_check',None)
        if preserve_check:result['operator_check']=previous_checks
        for item in owned:
            aid=item.get('id')
            if not aid:continue
            prior=dict(outcomes_by_id.get(aid,{}))
            if item.get('status')=='deleted':
                if prior:
                    prior.update(deleted=True,status='deleted');prior.pop('operator_check',None)
                    outcomes_by_id[aid]=prior
                continue
            if aid == result.get('agent_id') and result.get('deleted'):continue
            if aid in checked and not prior.get('operator_check'):
                prior['operator_check']=CMA._operator_check(
                    aid,'Agent cleanup requires an operator check; observing the original handle',sandbox_id)
            if now<prior.get('next_at',0) or (max_agent_deletions is not None and processed>=max_agent_deletions):
                if prior.get('operator_check'):checks.append(aid)
                else:pending.append(aid)
                continue
            processed+=1
            processed_ids.add(aid)
            agent_key=key+'-agent-'+aid
            if prior:agent_key+=sandbox_lifecycle.native('retire-suffix',cleanup=prior)
            try:outcome=CMA._retire_agent(self,aid,agent_key,item,sandbox_id,prior,now,sandbox_view=sandbox)
            except Exception as exc:
                outcome={**prior,'agent_id':aid,'stopped':False,'deleted':False,'status':item.get('status'),
                         'errors':[CMA._error('retire',exc)]}
            outcome=sandbox_lifecycle.native('retire-outcome',cleanup=prior,result=outcome,
                                             agent=aid,sweep=sandbox_id,now=now)
            outcomes_by_id[aid]=outcome
            if outcome.get('operator_check'):checks.append(aid)
            elif not outcome.get('deleted'):pending.append(aid)
        pending.extend(a.get('id') for a in owned if a.get('id') and
                       a.get('status')!='deleted' and a.get('id') not in processed_ids and
                       a.get('id') not in checks)
        pending=list(dict.fromkeys(pending))
        outcomes=list(outcomes_by_id.values())
        if outcomes:result['agent_cleanup']=outcomes
        if checks or preserve_check:
            operator={'kind':'cma-agent-cleanup','sandbox_id':sandbox_id,'agents':sorted(set(checks)),
                      'reason':'Engine-owned Agent cleanup requires an operator check; see agent outcomes'}
            if preserve_check:operator=previous_checks
            result.update(sandbox_id=sandbox_id,sandbox_retired=False,operator_check=operator,
                          agent_cleanup=outcomes,_agent_deletions=processed)
            if pending:result['owned_agents_pending']=pending
            return result
        if pending or agents.get('next'):
            result.update(sandbox_id=sandbox_id,sandbox_retired=False,agent_cleanup=outcomes,
                          owned_agents_pending=pending,_agent_deletions=processed,
                          reason='Engine Agent cleanup pending')
            if agents.get('next'):result['agent_inventory_pending']=True
            return result
        # Preserve other work in the Sandbox. The pool can classify ownership
        # across tasks; a task retirement knows only its own Agent identity.
        result.pop('owned_agents_pending',None);result.pop('agent_inventory_pending',None)
        if retired:
            return {**result,'sandbox_id':sandbox_id,'sandbox_retired':True,'_agent_deletions':processed}
        if sweep_owned:
            foreign=[a for a in items if not CMA._ours(a,owned_ids,task_ids) and
                     a.get('status')!='deleted']
        else:
            foreign=[a for a in items if a.get('id') not in owned_ids and
                     a.get('status')!='deleted']
        if foreign:
            foreign_ids=[a.get('id') for a in foreign if a.get('id')]
            retained={**result,'sandbox_id':sandbox_id,'sandbox_retired':False,
                      'reason':'Other Agent work found; retained Sandbox',
                      'foreign_agents':foreign_ids,'_agent_deletions':processed}
            # A task can share a pool Sandbox with other live tasks. Only the
            # pool's inventory sweep can decide that remaining work is foreign.
            retained.setdefault('foreign_agents_since',now)
            if sweep_owned or now-retained['foreign_agents_since']>=AGENT_CLEANUP_WAIT_SECONDS:
                retained['operator_check']={'kind':'cma-sandbox-cleanup','sandbox_id':sandbox_id,
                    'agents':foreign_ids,
                    'reason':'Foreign Agents remain; operator must reconcile them before Sandbox DELETE'}
            return retained
        workspaces=health_request(self.request,'/api/v1/sandboxes/'+sandbox_id+'/workspaces')
        if workspaces.get('next') or len(workspaces['items'])>1:
            return {**result,'sandbox_id':sandbox_id,'sandbox_retired':False,'reason':'Additional workspaces found; retained Sandbox',
                    '_agent_deletions':processed}
        result.pop('reason',None);result.pop('foreign_agents',None);result.pop('foreign_agents_since',None)
        if (sandbox.get('status')=='retiring' and not result.get('sandbox_delete_error')
                and (health_io() or result.get('sandbox_delete_requested'))):
            # A retiring GET could follow a lost reply. Bound that wait without
            # claiming acceptance. A refusal still needs the next numbered key.
            started=result.setdefault('sandbox_delete_started_at',now)
            check=sandbox_lifecycle.native('sandbox-wait-check',sandbox=sandbox_id,
                                           started=started,now=now)
            if check:result['operator_check']=check
            return {**result,'sandbox_id':sandbox_id,'sandbox_retired':False,
                    '_agent_deletions':processed}
        sandbox_attempts=int(result.get('sandbox_delete_attempts',0) or 0)
        sandbox_key=key+'-sandbox-delete'
        if sandbox_attempts:sandbox_key+='-retry-'+str(sandbox_attempts)
        try:
            _cleanup_write(self.request,'/api/v1/sandboxes/'+sandbox_id,'DELETE',None,sandbox_key)
        except Exception as exc:
            if CMA._gone(exc):
                return {**result,'sandbox_id':sandbox_id,'sandbox_retired':True,
                        'sandbox_status':'gone','sandbox_gone':True,
                        'sandbox_delete_outcome':'gone',
                        'sandbox_delete_requested':True,'_agent_deletions':processed}
            if getattr(exc,'code',None) is None:
                # The DELETE may have been admitted before the transport
                # failed. Preserve that uncertainty and the original key; a
                # later GET skips replay while CMA reports `retiring`, but
                # retries the same key if the Sandbox is still active.
                result.pop('sandbox_delete_error',None)
                result.setdefault('sandbox_delete_started_at',now)
                return {**result,'sandbox_id':sandbox_id,'sandbox_retired':False,
                        'sandbox_delete_requested':True,
                        'sandbox_transport_error':CMA._error('delete',exc),
                        '_agent_deletions':processed}
            if getattr(exc,'code',None) not in {400,409,422}:
                raise
            result.pop('sandbox_delete_started_at',None)
            result.pop('sandbox_delete_outcome',None)
            result.pop('sandbox_transport_error',None)
            updated={**result,'sandbox_id':sandbox_id,'sandbox_retired':False,
                     'sandbox_delete_attempts':sandbox_attempts+1,
                     'sandbox_delete_error':CMA._error('delete',exc),
                     'sandbox_delete_requested':False,'_agent_deletions':processed}
            if updated['sandbox_delete_attempts']>=3:
                updated['operator_check']={'kind':'cma-sandbox-cleanup','sandbox_id':sandbox_id,
                    'reason':'Sandbox DELETE was refused after three bounded attempts'}
            return updated
        result.pop('sandbox_delete_error',None)
        result.pop('sandbox_transport_error',None)
        result.setdefault('sandbox_delete_started_at',now)
        result['sandbox_delete_outcome']='accepted'
        try:
            sandbox=health_request(self.request,'/api/v1/sandboxes/'+sandbox_id)
        except Exception as exc:
            if CMA._gone(exc):
                return {**result,'sandbox_id':sandbox_id,'sandbox_retired':True,
                        'sandbox_status':'gone','sandbox_gone':True,
                        'sandbox_delete_requested':True,'_agent_deletions':processed}
            raise
        return {**result,'sandbox_id':sandbox_id,'sandbox_retired':sandbox.get('status')=='retired',
                'sandbox_delete_requested':True,'_agent_deletions':processed}


def output_text(response):
    """Read the final message; progress messages are separate durable items."""
    for item in reversed(response.get('output',[])):
        if item.get('type')!='message':continue
        chunks=[p.get('text','') for p in item.get('content',[]) if p.get('type')=='output_text']
        if any(chunks):return '\n'.join(chunks)
    return ''
