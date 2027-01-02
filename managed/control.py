"""Release-backed, single-writer coordinator for CMA work and Claude reviews.

Producers only upload immutable requests. The GitHub Actions concurrency group
is the live writer; local commands inspect, stage or sign, never race that writer.
Every external-call intent is checkpointed before the call. Mail requires an
activated, reconciled adapter; public publication/Mathesis submission is separate.
"""
from . import recording, cma_journal, inputs_bundle

import argparse
from contextlib import closing, contextmanager, nullcontext
from datetime import datetime, timezone
from functools import cache, lru_cache
import hashlib
import hmac
from itertools import zip_longest
import json
import math
import os
import re
from pathlib import Path
import subprocess
import sys
import shutil
import sqlite3
import tempfile
import time
import zipfile
from urllib.error import HTTPError, URLError

from .cma import CMA, output_text
from .firstcontact_greeting import firstcontact_greeting_gate, firstcontact_salutations
from .correspondence import enabled as correspondence_priority, linked_contacts
from .github_diagnostics import stderr_failure as github_failure
from .queue import GateError, canonical, digest, require
from .mail_domains import home_domains
from .tasks import (ACTIVE, CORRESPONDENCE_KINDS, KINDS, Tasks, POLICY_IDENTITY_MISMATCH, WORKFLOW_CHANGED, WORKFLOW_PIN_MISMATCH, matches_workflow,
                    LEGACY_SOURCE_PIN, LEGACY_STAGING_REPORT, SOURCE_STAGING_UNAVAILABLE, owners, policy_mismatch_hold, source_staging_hold,
                    unstarted, validate_request, validate_review_edit, validate_review_rebind)
from .registry import email, firstcontact_gate, gate_reads
from .thread_staging import (answer_continuation, effective_inputs, later_inbound_task,
                             newer_conversation_task, LEGACY_RESOLUTION_REASON)
from .tick import (SaveReserveReached, Tick, allowed, artifact_io_budget, artifact_io_timeout,
                   check_health_command, diagnostic_id, health_io, measure, phase, raise_health_timeout, unit, units)
from .lanes import at_share, interleave, lane as lane_of, summary as lane_summary, validate as validate_lanes
from .sandbox_pool import kind_routes, local_kind, local_queued
from . import note_closure, note_revisions, recheck, sandbox_lifecycle
from .formalization_requests import BACKFILL_PREFIX
from .prior_work_issues import BACKFILL_PREFIX as PRIOR_WORK_BACKFILL

from .location import DATA_ROOT as ROOT, DATA_REPO as REPO, DATA_BRANCH, ENGINE_ROOT, ENGINE_REPO, load_config, settings, source_head
from .policy import committed_text, policy_text, verify_commit

FIRSTCONTACT_OPENING_PHRASE = 'connects knowledge'
FIRSTCONTACT_CLOSING_ERROR = 'First-contact closing must use the required invitation, paragraphs and signature'
TAG='outreach-control'
MAIL_PACKET_MAX_BYTES=25*1024*1024
RESULT_REPAIR_LIMIT=2
WORKFLOW_REPIN_LIMIT=8
UPLIFT_RECOVERY_LIMIT=8
LEGACY_SOURCE_PIN_LIMIT=8
UPLIFT_REFUSALS=frozenset({'ineligible', 'task-evidence', 'delivery-attempt', 'task-history',
                           'parent-gate', 'lineage', 'parent-history', 'workflow-binding'})
LOCAL_CHECK_LIMIT=32
LOCAL_LETTER_KINDS=CORRESPONDENCE_KINDS | {'firstcontact'}
TRANSIENT_HTTP={401,408,429,500,502,503,504}
RESOLUTION_RETRIES=8
RESULT_REPAIR_REASON='Completed CMA result needs repair: '
ORACLE_CAPACITY_MAX_AGE=15*60
ORACLE_CAPACITY_STATUS_KEY='oracle_capacity'
ORACLE_CAPACITY_UNSET=object()


def _oracle_time(value):
    if isinstance(value,datetime):
        result=value
    elif isinstance(value,(int,float)):
        result=datetime.fromtimestamp(value,timezone.utc)
    elif isinstance(value,str):
        result=datetime.fromisoformat(value.replace('Z','+00:00'))
    else:
        return None
    return result.astimezone(timezone.utc) if result.tzinfo else result.replace(tzinfo=timezone.utc)


def _oracle_iso(value):
    return _oracle_time(value).isoformat(timespec='seconds').replace('+00:00','Z')


def _oracle_number(value):
    return value if isinstance(value,int) and not isinstance(value,bool) and value>=0 else None


def _oracle_workers(payload):
    value=payload.get('workers') if isinstance(payload,dict) else None
    if isinstance(value,list):return value
    if isinstance(value,dict):
        for key in ('items','workers'):
            if isinstance(value.get(key),list):return value[key]
        if all(isinstance(item,dict) for item in value.values()):return list(value.values())
    for key in ('active_workers','items','worker_statuses','worker_list'):
        value=payload.get(key) if isinstance(payload,dict) else None
        if isinstance(value,list):return value
        if isinstance(value,dict) and all(isinstance(item,dict) for item in value.values()):return list(value.values())
    nested=payload.get('data') if isinstance(payload,dict) else None
    if isinstance(nested,dict) and nested is not payload:return _oracle_workers(nested)
    return []


def _oracle_field(worker,keys):
    for key in keys:
        if key in worker:return worker[key]
    return None


def summarize_oracle_capacity(payload,now=None):
    """Reduce one pool response to the safe, prompt-facing capacity snapshot."""
    if not isinstance(payload,dict):raise ValueError('Oracle pool status is not an object')
    now=_oracle_time(datetime.now(timezone.utc) if now is None else now)
    workers=_oracle_workers(payload)
    available=cooling=0;recoveries=[]
    for worker in workers:
        if not isinstance(worker,dict):continue
        cooldown=_oracle_time(_oracle_field(worker,('cooldown_until','cooldownUntil','cooldown_end','cooldown_expires_at')))
        cooling_now=bool(cooldown and cooldown>now)
        if cooling_now:
            cooling+=1;recoveries.append(cooldown)
        seen_flag=_oracle_field(worker,('seen_recently','recently_seen'))
        seen_ago=_oracle_field(worker,('last_seen_secs_ago',))  # measured broker field (2026-11-02)
        seen=_oracle_time(_oracle_field(worker,('seen_at','last_seen_at','last_seen','updated_at','heartbeat_at')))
        recent=(seen_flag if isinstance(seen_flag,bool) else
                0 <= seen_ago <= ORACLE_CAPACITY_MAX_AGE if isinstance(seen_ago,(int,float)) else
                seen is None or -60 <= (now-seen).total_seconds() <= ORACLE_CAPACITY_MAX_AGE)
        if not cooling_now and recent:available+=1
    total=len(workers)
    if not workers:
        source=payload.get('data') if isinstance(payload.get('data'),dict) else payload
        summary=source.get('workers') if isinstance(source.get('workers'),dict) else source
        total=next((value for key in ('workers','worker_count','total_workers','total')
                    if (value:=_oracle_number(summary.get(key))) is not None),0)
        available=next((value for key in ('available','available_workers')
                        if (value:=_oracle_number(summary.get(key))) is not None),0)
        cooling=next((value for key in ('cooling','cooling_workers','cooldown_workers')
                      if (value:=_oracle_number(summary.get(key))) is not None),0)
        recovery=summary.get('earliest_recovery') or source.get('earliest_recovery')
        if recovery:
            parsed=_oracle_time(recovery)
            if parsed and parsed>now:recoveries.append(parsed)
    source=payload.get('data') if isinstance(payload.get('data'),dict) else payload
    queued=next((value for key in ('queued','queue_depth','queue_length','queue_count','queued_tasks','pending','pending_count')
                 if (value:=_oracle_number(source.get(key))) is not None),None)
    queue=source.get('queue')
    if queued is None:queued=_oracle_number(queue)
    if queued is None and isinstance(queue,dict):
        queued=next((value for key in ('queued','depth','length','count','pending')
                     if (value:=_oracle_number(queue.get(key))) is not None),None)
    if queued is None:queued=0
    total=max(total,available+cooling)
    return {'checked_at':_oracle_iso(now),'workers':total,'available':available,
            'cooling':cooling,'earliest_recovery':_oracle_iso(min(recoveries)) if recoveries else None,
            'queued':queued}


def oracle_capacity_constrained(snapshot):
    return bool(snapshot and (snapshot.get('available',0)<3 or
                              (snapshot.get('workers',0)>0 and snapshot.get('cooling',0)*2>snapshot['workers'])))


def oracle_capacity_line(snapshot):
    if not snapshot:return ''
    available=snapshot.get('available',0);workers=snapshot.get('workers',0)
    cooling=snapshot.get('cooling',0);queued=snapshot.get('queued',0)
    line=('COORDINATOR ORACLE CAPACITY: {}/{} workers available; {} cooling; {} queued.'
          .format(available,workers,cooling,queued))
    if oracle_capacity_constrained(snapshot):
        recovery=snapshot.get('earliest_recovery') or 'the next capacity check'
        line+=(' Oracle capacity is constrained until {}: make at most one short Oracle attempt per required step; '
               'for note/reply gap checks use one independent Codex referee pass instead and record it; '
               'for a required journal-editor assessment, do not hold the round — complete the round, '
               'mark editor_assessment pending in the evidence and self_audit, and the coordinator will request it in a later round.'
               .format(recovery))
    return line


def oracle_capacity_snapshot(tasks):
    row=tasks.db.execute('SELECT payload FROM pipeline_state WHERE key=?',(ORACLE_CAPACITY_STATUS_KEY,)).fetchone()
    if not row:return None
    try:value=json.loads(row[0])
    except (TypeError,ValueError):return None
    return value if isinstance(value,dict) else None


def refresh_oracle_capacity(ledger,fetcher=None,now=None):
    """Best-effort status read; an error preserves the last safe snapshot."""
    try:
        from .credentials import oracle_pool_status
        payload=oracle_pool_status(fetcher)
        if payload is None:return None
        snapshot=summarize_oracle_capacity(payload,now=now)
    except Exception:
        return None
    ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                            (ORACLE_CAPACITY_STATUS_KEY,canonical(snapshot)))
    return snapshot


def _upload_with_retention(releases,upload,name,protect=()):
    """Retry only an explicit capacity rejection, preserving pending work."""
    from .run_log import TICK_LOGS_KEPT, RUN_LOGS_KEPT, log_name
    try:return upload()
    except RuntimeError as exc:
        if 'file_count limited' not in str(exc):raise
        # At capacity, give up read grace first (never the live pointer,
        # committed run history or explicit protection), then excess tick
        # and run logs, the oldest diagnostic, and finally covered inputs.
        # Stop after the first cleanup that frees space.
        incoming=name if name.startswith('run-log-') else log_name()
        for cleanup in (lambda:releases.prune_snapshots(SNAPSHOTS_KEPT,{name,*protect},read_grace=False),
                        lambda:releases.prune_logs(TICK_LOGS_KEPT,tick=True,
                                              incoming=name if name.startswith('tick-log-') else None),
                        lambda:releases.prune_logs(RUN_LOGS_KEPT,tick=False,incoming=incoming),
                        lambda:releases.evict_oldest_log({name,*protect}),
                        releases.prune_ingested):
            if cleanup():break
        return upload()


class Releases:
    def __init__(self,repo=REPO,tag=TAG,clock=time.time):self.repo=repo;self.tag=tag;self.clock=clock
    # Generic retries are read-only. pointer() reconciles its idempotent edit.
    # Fields and input imply a request body even with an explicit GET method.
    READ_ONLY=(('release','download'),('release','view'))
    RETRY_DELAYS=(2,5)
    TRANSIENT_FAILURE=re.compile(
        rb'HTTP 5\d\d|No server is currently available|connection reset|'
        rb'connection aborted|unexpected EOF|TLS handshake timeout|i/o timeout', re.IGNORECASE)

    @classmethod
    def _read_only(cls,args):
        if tuple(args[:2]) in cls.READ_ONLY:return True
        if not args or args[0]!='api':return False
        options=iter(args[1:])
        for arg in options:
            if (arg.startswith(('-f','-F')) or
                    arg.split('=',1)[0] in {'--field','--raw-field','--input'}):return False
            if arg in {'-X','--method'}:
                if next(options,None)!='GET':return False
            elif arg.startswith('--method='):
                if arg.split('=',1)[1]!='GET':return False
            elif arg.startswith('-X'):
                if arg[2:].removeprefix('=')!='GET':return False
            elif arg.startswith('-') and not arg.startswith('--'):
                # Short clusters can hide writes (for example -iXPOST or -if).
                if arg[1:2] in {'H','p','q','t'}:
                    if len(arg)==2:next(options,None)
                elif arg not in {'-i','-s'}:return False
        return True

    def run(self,*args,missing=False):
        def attempt():
            health=health_io()
            started=health.tick.clock() if health else None
            timeout=artifact_io_timeout()
            result=recording.run(['gh',*args],record_adapter='releases',capture_output=True,timeout=timeout)
            if health and health.tick.clock()-started>=timeout:
                raise TimeoutError('Late pool health Release response')
            return check_health_command(result)
        done=attempt()
        for delay in (self.RETRY_DELAYS if self._read_only(args) else ()):
            if not done.returncode or not self.TRANSIENT_FAILURE.search(done.stderr):break
            time.sleep(artifact_io_timeout(delay))
            done=attempt()
        if done.returncode:
            if missing and b'(HTTP 404)' in done.stderr:return None
            stderr = done.stderr.decode(errors='replace')
            error = RuntimeError('GitHub release operation failed: ' + stderr[-500:])
            error.github_diagnostic = github_failure(stderr, args)
            error.github_transient = bool(self.TRANSIENT_FAILURE.search(done.stderr))
            raise error
        return done.stdout
    def release(self):
        raw=self.run('api',f'repos/{self.repo}/releases/tags/{self.tag}',missing=True)
        value=json.loads(raw) if raw else None
        if value:self._journal_release_id=value['id']
        return value
    def ensure(self):
        if self.release() is None:
            self.run('release','create',self.tag,'--repo',self.repo,'--title','Private Outreach task ledger',
                     '--notes',canonical({'schema_version':1,'snapshot':None}),'--target',DATA_BRANCH,'--prerelease','--latest=false')
    def require_private(self):
        raw = self.run('api', f'repos/{self.repo}', '--jq', '.private')
        require(raw.strip() == b'true', 'Private data operations require a private repository')

    def send_journal_assets(self):
        rel = self.release()
        if rel is None or not rel.get('id') or not isinstance(rel.get('assets'), list):return []
        from .note_chain import call_native
        return call_native({'schema':'outreach.send-journal-io.v1', 'operation':'inventory',
                            'repository':self.repo, 'release_id':rel['id']},
                           program='outreach-creation-recovery')

    def send_checkpoint(self, receipt, *, timeout=None):
        from .note_chain import call_native
        from .send_journal import RECEIPT_IO_SECONDS
        return call_native({'schema':'outreach.send-journal-io.v1', 'repository':self.repo,
                            'release_id':self._journal_release_id, 'receipt':receipt},
                           program='outreach-creation-recovery', timeout=min(timeout,RECEIPT_IO_SECONDS)
                           if timeout is not None else RECEIPT_IO_SECONDS)

    def cma_checkpoint(self, receipt):
        from .note_chain import call_native
        from .send_journal import journal_receipt_io_seconds
        io_seconds=journal_receipt_io_seconds(len(canonical(receipt).encode()))
        request={'schema':'outreach.send-journal-io.v1', 'operation':'cma-checkpoint',
                 'repository':self.repo, 'release_id':self._journal_release_id, 'receipt':receipt}
        def upload():
            # The child owns three gh calls. Give it the remaining allowance
            # on each attempt, including the explicit capacity retry.
            bounded=health_io() is not None
            timeout=artifact_io_timeout(io_seconds)
            payload={**request,'health_seconds':timeout} if bounded else request
            result=call_native(payload,program='outreach-creation-recovery',timeout=timeout,
                               kill_group=bounded)
            if result.get('error')=='deadline':raise TimeoutError('Pool health journal deadline')
            if result.get('error')=='file_count limited':raise RuntimeError('file_count limited')
            return result
        return _upload_with_retention(self,upload,'cma-journal')

    def download_chain(self, pointer, folder):
        from .note_chain import call_native
        request={'schema':'outreach.send-journal-io.v1','operation':'cma-download',
                 'repository':self.repo,'tag':self.tag,'pointer':pointer}
        require(call_native(request,str(folder),program='outreach-creation-recovery',
                            timeout=390) is True,'Incomplete journal download')

    def prune_logs(self, keep, *, tick, incoming=None):
        from .run_log import log_run_id, log_workflow_id
        release = self.release()
        if release is None:return 0
        prefix = 'tick-log-' if tick else 'run-log-'
        query = f'.[]|select(.name|startswith("{prefix}"))|[.id,.name]|@tsv'
        raw = self.run('api', '--paginate', f'repos/{self.repo}/releases/{release["id"]}/assets',
                       '--jq', query)
        assets = sorted((line.split('	') for line in raw.decode().splitlines() if line),
                        key=lambda row: row[1])
        names=[row[1] for row in assets]
        if incoming:names.append(incoming)
        # Tick files have one window; step logs have a run window per workflow.
        retained={}
        for name in sorted(names,reverse=True):
            workflow=None if tick else log_workflow_id(name)
            group=name if tick else log_run_id(name)
            # Bound names also advance the old shared window, so historical
            # logs without workflow metadata age out rather than live forever.
            for scope in ((workflow,None) if workflow is not None else (None,)):
                groups=retained.setdefault(scope,set())
                if len(groups)<keep:groups.add(group)
        victims=[row for row in assets if (row[1] if tick else log_run_id(row[1])) not in
                 retained[None if tick else log_workflow_id(row[1])]]
        for asset_id, _ in victims:
            self.run('api', '-X', 'DELETE', f'repos/{self.repo}/releases/assets/{asset_id}')
        return len(victims)

    def evict_oldest_log(self,protect=()):
        """At capacity, sacrifice one diagnostic before durable input assets."""
        rel=self.release()
        if rel is None:return 0
        raw=self.run('api','--paginate',f'repos/{self.repo}/releases/{rel["id"]}/assets',
                     '--jq','.[]|[.id,.name,.created_at]|@tsv')
        rows=(line.split('\t') for line in raw.decode().splitlines() if line)
        oldest=min((row for row in rows if row[1].startswith(('tick-log-','run-log-')) and row[1] not in protect),
                   key=lambda row:(row[2],row[1]),default=None)
        if oldest is None:return 0
        self.run('api','-X','DELETE',f'repos/{self.repo}/releases/assets/{oldest[0]}')
        return 1

    def fetch_workflow_revision(self, revision, *, engine=False):
        """Restore a historical pin into the checkout that owns it."""
        try:
            result = recording.run(
                ['git', 'fetch', '--depth=1', '--no-tags', '--no-write-fetch-head', 'origin', revision],
                cwd=ENGINE_ROOT if engine else ROOT,
                env={**os.environ, 'GIT_TERMINAL_PROMPT': '0'},
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                timeout=artifact_io_timeout(5), kill_group=True)
            return result.returncode == 0
        except (OSError, subprocess.TimeoutExpired):
            return False

    def upload(self,path):
        # Duplicate content is a replay, never a clobber of a prior request.
        rel=self.release();old=next((a for a in rel['assets'] if a['name']==path.name),None)
        if old:
            with path.open('rb') as stream:sha=hashlib.file_digest(stream,'sha256').hexdigest()
            require(old.get('digest')=='sha256:'+sha,'Existing immutable asset differs')
            return
        self.run('release','upload',self.tag,str(path),'--repo',self.repo)

    def upload_retained(self,path,protect=()):
        return _upload_with_retention(self,lambda:self.upload(path),path.name,protect)

    def snapshot_rows(self,rel):
        raw=self.run('api','--paginate',f'repos/{self.repo}/releases/{rel["id"]}/assets',
                     '--jq','.[]|select(.name|startswith("state-"))|[.id,.name,.created_at]|@tsv')
        return [line.split('\t') for line in raw.decode().splitlines() if line.strip()]

    def prune_snapshots(self,keep,protect=(),*,read_grace=True):
        """Preserve the committed chain plus at most six best-effort recent extras."""
        rel=self.release()
        if rel is None:return 0
        try:pointer=json.loads(rel.get('body') or '{}')
        except (TypeError,ValueError):return 0
        if not cma_journal.valid_pointer(pointer):return 0
        if not isinstance(pointer.get('snapshot'),dict):return 0
        current=(pointer.get('snapshot') or {}).get('name')
        if not current:return 0
        rows=self.snapshot_rows(rel)
        protected=set(protect)
        protected.add(current)
        protected.update(item['name'] for item in pointer.get('run_history',[])[:max(keep-1,0)])
        if read_grace:protected.update(snapshot_read_grace(rows,protected,getattr(self,'clock',time.time)()))
        victims=[r for r in rows if r[1] not in protected]
        deleted=0
        for row in units(self,'snapshot-prune',victims,key=lambda r:r[0]):
            self.run('api','-X','DELETE',f'repos/{self.repo}/releases/assets/{row[0]}');deleted+=1
        return deleted
    def snapshot_receipts(self,snapshot):
        """Read receipts from verified immutable bytes, without migrating them."""
        with tempfile.TemporaryDirectory() as folder:
            path=self.download(snapshot['name'],folder)
            with path.open('rb') as stream:
                require(hashlib.file_digest(stream,'sha256').hexdigest()==snapshot['sha256'],
                        'Control snapshot mismatch')
            db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)
            try:
                if not db.execute("SELECT 1 FROM sqlite_master WHERE name='input_asset_receipts'").fetchone():return {}
                return dict(db.execute('SELECT identity,generation FROM input_asset_receipts'))
            finally:db.close()

    def prune_ingested(self,receipts=None):
        """Sweep unreferenced CMA assets and durably covered input identities."""
        from .run_log import journal_diagnostic
        from .send_journal import native
        rel=self.release()
        if rel is None:return 0
        pointer=json.loads(rel.get('body') or '{}')
        if not cma_journal.valid_pointer(pointer) or not pointer.get('snapshot'):return 0
        # Check release pressure before either optional deadline gate. The
        # paginated listing is also the inventory for this sweep.
        raw=self.run('api','--paginate',f'repos/{self.repo}/releases/{rel["id"]}/assets?per_page=100',
                     '--jq','.[]|[.id,.name,.created_at,(.digest // "")]|@tsv')
        rows=[line for line in raw.decode().splitlines() if line.strip()]
        limit=None
        if getattr(self,'tick',None):
            limit=native('input-prune-limit',asset_count=len(rows))
            if limit is None and not allowed(self,'maintenance','input-prune'):return 0
        deleted=0
        try:
            history=pointer.get('run_history',[])
            covered=set()
            if len(history)>=SNAPSHOTS_KEPT-1:
                if receipts is None:receipts=self.snapshot_receipts(pointer['snapshot'])
                oldest_generation=history[-1].get('generation')
                if oldest_generation is not None:
                    receipts={identity:first for identity,first in receipts.items() if first<=oldest_generation}
                if receipts:
                    oldest=self.snapshot_receipts(history[-1])
                    covered={identity for identity,first in receipts.items() if oldest.get(identity)==first}
            victims=[];journals=[]
            for line in rows:
                asset_id,name,created,asset_digest=(line.split('\t')+['',''])[:4]
                asset={'id':asset_id,'name':name,'digest':asset_digest or None}
                if name.startswith('cma-journal-'):
                    journals.append(dict(asset,created_at=created))
                elif name.startswith((*INPUT_PREFIXES,'send-journal-')) and name.endswith('.json') and input_identity(asset) in covered:
                    victims.append((asset_id,name))
            if journals:
                victims.extend((a['id'],a['name']) for a in native('prune',pointer=pointer,assets=journals,
                               now=getattr(self,'clock',time.time)(),covered={}))
            selected=units(self,'input-prune',victims,key=lambda r:r[0]) if limit is None else victims[:limit]
            for asset_id,name in selected:
                _delete_input(self,asset_id,name);deleted+=1
        finally:
            if limit is not None:
                journal_diagnostic(f'input-prune mandatory assets={len(rows)} deleted={deleted}')
        return deleted

    def prune_journal(self, receipts):
        """Mandatory bounded sweep; independent of optional maintenance units."""
        from .send_journal import native
        rel=self.release()
        if rel is None:return 0
        pointer=json.loads(rel.get('body') or '{}')
        if not cma_journal.valid_pointer(pointer) or not pointer.get('snapshot'):return 0
        plan=native('prune-coverage',pointer=pointer,receipts=receipts)
        oldest=plan['snapshot'];eligible=plan['receipts']
        cache=getattr(self,'_journal_coverage_cache',None)
        if eligible and (cache is None or cache[0]!=oldest['name']):
            cache=(oldest['name'],self.snapshot_receipts(oldest))
            self._journal_coverage_cache=cache
        victims=native('prune', pointer=pointer, assets=_journal_rows(self,rel),
                       now=getattr(self,'clock',time.time)(),covered=eligible, retained=cache[1] if eligible else {})
        for asset in victims:
            _delete_input(self,asset['id'],asset['name'])
        return len(victims)

    def prune_absorbed(self, handles):
        from .send_journal import native
        with artifact_io_budget(time.monotonic,time.monotonic()+JOURNAL_CLEANUP_SECONDS):
            rel=self.release()
            assets=[a for a in _journal_rows(self,rel) if a['name'].startswith('cma-journal-')]
            victims=native('prune',pointer=json.loads(rel['body']),assets=assets,absorbed=handles)
            remaining=len(assets)
            for asset in victims:
                try:_delete_input(self,asset['id'],asset['name'])
                except (TimeoutError,subprocess.TimeoutExpired):break
                except (RuntimeError,OSError):continue
                remaining-=1
            return remaining

    def download(self,name,folder):
        self.run('release','download',self.tag,'--repo',self.repo,'--pattern',name,'--dir',str(folder))
        return Path(folder)/name
    def create_task_release(self,tag):
        self.run('release','create',tag,'--repo',self.repo,'--title',tag,
                 '--notes','Private task deliverables; no scientific publication.',
                 '--target',DATA_BRANCH,'--prerelease','--latest=false')
    def task_assets(self,tag):
        raw=self.run('api',f'repos/{self.repo}/releases/tags/{tag}','--jq','.assets',missing=True)
        return {asset['name']:asset for asset in json.loads(raw)} if raw is not None else None
    def upload_task_batch(self,paths,tag,listings):
        if tag not in listings:
            exists=self.run('api',f'repos/{self.repo}/releases/tags/{tag}','--jq','.id',missing=True)
            listings[tag]=self.task_assets(tag) if exists is not None else None
        old=listings[tag]
        if old is None:
            self.create_task_release(tag)
        # A previous attempt may have uploaded some files before failing.
        # Leave those immutable and let the caller verify every asset.
        missing=[str(path) for path in paths if path.name not in (old or {})]
        if missing:
            del listings[tag]
            self.run('release','upload',tag,*missing,'--repo',self.repo)
            listings[tag]=self.task_assets(tag)
    def preserve_task(self,path,tag):
        rel=self.run('api',f'repos/{self.repo}/releases/tags/{tag}',missing=True)
        if rel is None:
            self.create_task_release(tag)
            rel=self.run('api',f'repos/{self.repo}/releases/tags/{tag}')
        old=next((a for a in json.loads(rel)['assets'] if a['name']==path.name),None)
        if old:
            require(old.get('digest')=='sha256:'+hashlib.sha256(path.read_bytes()).hexdigest(),
                    'Existing immutable task artifact differs')
            return
        self.run('release','upload',tag,str(path),'--repo',self.repo)
    def pointer(self,pointer,folder):
        body=canonical(pointer)
        path=Path(folder)/'pointer.json';path.write_text(body)
        def read_body():
            return json.loads(self.run('release','view',self.tag,'--repo',self.repo,'--json','body'))['body']
        try:previous=read_body()
        except Exception as exc:
            raise_health_timeout(exc)
            previous=None
        original=None
        for attempt in range(len(self.RETRY_DELAYS)+1):
            try:
                self.run('release','edit',self.tag,'--repo',self.repo,'--notes-file',str(path))
                return
            except RuntimeError as exc:
                if not getattr(exc,'github_transient',False):raise
                if original is None:original=exc
            # A failed response can hide a successful write. Only the exact
            # known previous body permits another edit under the coordinator fence.
            try:observed=read_body()
            except Exception as exc:
                raise_health_timeout(exc)
                raise original from exc
            if observed==body:return
            if previous is None or observed!=previous or attempt==len(self.RETRY_DELAYS):raise original
            time.sleep(artifact_io_timeout(self.RETRY_DELAYS[attempt]))


SNAPSHOTS_KEPT=3
JOURNAL_CLEANUP_SECONDS=30
SNAPSHOT_READ_GRACE_SECONDS=1200
SNAPSHOT_READ_GRACE_MAX_EXTRA=6
SNAPSHOT_READ_ATTEMPTS=3
INPUT_PREFIXES=('request-','local-result-','submission-review-','review-','decision-','draft-revision-','mathesis-','prompt-requeue-','failed-requeue-','staging-requeue-','owner-draft-close-','shortnote-reopen-','firstcontact-rederive-','pool-adopt-','pool-clear-check-','task-clear-check-','independent-review-reset-','journal-resolution-',BACKFILL_PREFIX+'-',PRIOR_WORK_BACKFILL+'-')
SAVE_INTERVAL=45
INGEST_REJECTION_LIMIT=3


def _delete_input(releases,asset_id,name):
    releases.run('api','-X','DELETE',f'repos/{releases.repo}/releases/assets/{asset_id}')
    if name.startswith('cma-journal-'):
        releases.journal_deleted=getattr(releases,'journal_deleted',0)+1


def _journal_rows(releases,rel):
    raw=releases.run('api','--paginate',f'repos/{releases.repo}/releases/{rel["id"]}/assets?per_page=100',
                     '--jq','.[]|select(.name|startswith("send-journal-") or startswith("cma-journal-"))|[.id,.name,.created_at,(.digest // "")]|@tsv')
    assets=[]
    for line in raw.decode().splitlines():
        if not line.strip():continue
        asset_id,name,created,asset_digest=(line.split('\t')+['',''])[:4]
        assets.append({'id':asset_id,'name':name,'digest':asset_digest or None,'created_at':created})
    return assets


def snapshot_read_grace(rows,protected,now):
    """Newest extras only; missing/invalid provider timestamps earn no grace.

    This legacy policy mirrors outreach_core::snapshot_retention::read_grace.
    It never promotes in-run uploads into committed rollback history. The
    1200s value is an age ceiling, not a download lease: at 45s saves the six
    extras span about 270s (less with forced saves). Operator reads use the
    committed chain; exceptional live reads still use bounded missing retries.
    """
    recent=[]
    for row in rows:
        if row[1] in protected or len(row)<3:continue
        try:
            created=datetime.fromisoformat(row[2].replace('Z','+00:00'))
            if created.tzinfo is None:continue
            at=created.timestamp()
        except (AttributeError,TypeError,ValueError,OverflowError):continue
        if 0<=now-at<=SNAPSHOT_READ_GRACE_SECONDS:recent.append((at,row[1]))
    return {name for _,name in sorted(recent,reverse=True)[:SNAPSHOT_READ_GRACE_MAX_EXTRA]}


def ingest_rejections(tasks):
    row=tasks.db.execute("SELECT payload FROM pipeline_state WHERE key='ingest_rejected'").fetchone()
    return json.loads(row[0]) if row else {}


def given_up_digests(rejections):
    return {sha for sha,entry in rejections.items() if entry['attempts']>=INGEST_REJECTION_LIMIT}


def input_identity(asset):
    # A new asset (even with equal bytes or a reused name) needs its own receipt.
    return canonical([str(asset.get('id','')),asset['name'],asset.get('digest')])


class Ledger:
    def __init__(self,releases,folder,clock=time.monotonic,*,operator_read=False):
        from .run_log import coordinator_run_id
        self.releases=releases;self.folder=Path(folder)
        self.clock=clock;self.last_saved_at=None;self.saved_version=None
        self.run_id=coordinator_run_id();self.published_run=None;self.run_history=[]
        self.connector_errors=[];self.snapshot=None;self.operator_committed=False
        rel=releases.release();self.generation=0;self.current=None
        if rel:
            for attempt in range(SNAPSHOT_READ_ATTEMPTS):
                pointer=json.loads(rel.get('body') or '{}')
                require(cma_journal.valid_pointer(pointer),'Unknown control ledger')
                snap=pointer.get('snapshot')
                if operator_read:
                    from .operator_snapshot import plan
                    selected=plan('select',pointer=pointer)
                    snap=selected['snapshot'];self.operator_committed=selected['committed']
                require(snap or attempt==0,'Control snapshot disappeared during restore')
                if not snap:break
                try:path=releases.download(snap['name'],self.folder)
                except RuntimeError as exc:
                    # Refresh and reselect the same source policy after a
                    # missing asset. Other errors/digest mismatches fail closed.
                    if attempt+1>=SNAPSHOT_READ_ATTEMPTS or not re.search(
                            r'no assets match the file pattern|\bHTTP 404\b',str(exc),re.I):raise
                    (self.folder/snap['name']).unlink(missing_ok=True)
                    rel=releases.release()
                    require(rel is not None,'Control ledger disappeared during restore')
                    continue
                with path.open('rb') as stream:
                    require(hashlib.file_digest(stream,'sha256').hexdigest()==snap['sha256'],'Control snapshot mismatch')
                path.rename(self.folder/'state.sqlite3')
                self.generation=pointer['generation'];self.current=snap['name']
                self.published_run=pointer.get('run_id')
                self.snapshot=({**snap} if self.operator_committed else
                               {**snap,'generation':self.generation,'run_id':self.published_run})
                self.run_history=pointer.get('run_history',[])[:SNAPSHOTS_KEPT-1]
                break
        if rel and not self.operator_committed and 'cma_journal' in pointer:
            cma_journal.restore(self, pointer)
        if recording.enabled():recording.pointer('start', json.loads(rel.get('body') or '{}') if rel else None)
        if recording.enabled():
            self._recording_baseline=recording.snapshot_index(self.folder/'state.sqlite3')
            self._recording_saved_input=recording.snapshot_receipt(self.folder/'state.sqlite3',self.snapshot)
        self.tasks=Tasks(self.folder/'state.sqlite3')
        self._cma_journal = (cma_journal.Journal(self,rel) if not operator_read and
                             callable(getattr(releases,'cma_checkpoint',None)) else None)
        if self._cma_journal and self.snapshot and not self.tasks.migrated:
            self._cma_journal.mark(self,pointer)
            self.saved_version=self._cma_journal.version
    def version(self):
        # Queue borrows this writer. Still reject commits from any other connection.
        db=self.tasks.db
        return (db.total_changes,db.execute('PRAGMA data_version').fetchone()[0],
                db.execute('PRAGMA main.schema_version').fetchone()[0])
    @recording.save_pointer
    def save(self,force=False,*,final=False,cma=None):
        try:
            return self._save(force,final,cma)
        finally:
            if final and self._cma_journal:
                self._cma_journal.finish(self)

    def _save(self,force,final,cma):
        """Debounce replayable progress. Force a barrier before external effects.

        The final tick save must absorb any live chain even if no rows changed
        since the last barrier. A failed forced save must prevent the call.
        """
        force=force or final
        version=self.version()
        journal=self._cma_journal
        if version==self.saved_version:
            chain=journal and journal.pointer and 'cma_journal' in journal.pointer
            if chain:
                if not final:return False
            elif self.published_run==self.run_id or not force:return False
            else:
                # Unchanged new run: advance retention without another upload.
                return self._commit_snapshot(version,self.current,self.snapshot['sha256'])
        if force and getattr(self, '_delivery_journal_active', False):
            from .send_journal import force as journal_force
            journal_force(self)
        if not force and self.last_saved_at is not None and self.clock()-self.last_saved_at<SAVE_INTERVAL:
            return False
        require(not self.tasks.db.in_transaction,'Uncommitted ledger checkpoint')
        if final:
            reason='final tick-end'
        elif not self.snapshot:
            reason='missing-base initial'
        elif not journal:
            reason='journal-unavailable adapter'
        elif not journal.pointer:
            reason='migration startup'
        else:
            reason=journal.publish(self,version,cma)
            if reason is None:
                self.saved_version=journal.version
                self.last_saved_at=self.clock()
                return True
        from .run_log import snapshot_full_reason
        snapshot_full_reason(reason)
        with measure(self,'snapshot-full'):
            return self._save_full(version)

    def _save_full(self,version):
        path=self.folder/'next.sqlite3';self.tasks.snapshot(path)
        with path.open('rb') as stream:sha=hashlib.file_digest(stream,'sha256').hexdigest()
        target=path.with_name('state-'+sha+'.sqlite3')
        if target.name==self.current and self.published_run==self.run_id:
            # A fresh process has no saved_version yet. Repointing at the same
            # bytes within the same run adds no new checkpoint or coverage.
            path.unlink()
            if self._cma_journal:
                version=self._cma_journal.mark(self,{'schema_version':1,'generation':self.generation,
                    'snapshot':{'name':target.name,'sha256':sha},'run_id':self.run_id,
                    'run_history':self.run_history},expected=version)
            self.saved_version=version;self.last_saved_at=self.clock()
            return False
        path.rename(target)
        upload=getattr(self.releases,'upload_retained',self.releases.upload)
        upload(target)
        result=self._commit_snapshot(version,target.name,sha)
        try:target.unlink()
        except OSError:pass  # Local cleanup cannot invalidate a committed save.
        return result

    def _commit_snapshot(self,version,name,sha):
        generation=self.generation+1
        history=self.run_history
        if self.snapshot and self.published_run!=self.run_id:
            # History tracks full snapshots. An interrupted run's journal
            # changes enter the next final snapshot without a separate entry.
            history=[self.snapshot,*history][:SNAPSHOTS_KEPT-1]
        pointer={'schema_version':1,'generation':generation,
            'snapshot':{'name':name,'sha256':sha},
            'run_id':self.run_id,'run_history':history}
        self.releases.pointer(pointer,self.folder)
        if self._cma_journal:version=self._cma_journal.mark(self,pointer,expected=version)
        self.generation=generation;self.current=name
        self.snapshot={'name':name,'sha256':sha,'generation':generation,'run_id':self.run_id}
        self.published_run=self.run_id;self.run_history=history
        self.saved_version=version;self.last_saved_at=self.clock()
        if hasattr(self.releases,'prune_snapshots'):
            # Part of publication, outside the optional maintenance deadline.
            try:self.releases.prune_snapshots(SNAPSHOTS_KEPT,{self.current})
            except Exception as exc:
                # The pointer is already live. A health timeout still ends the
                # unit before any new CMA action. Other prune failures remain
                # advisory and never invalidate the durable checkpoint.
                raise_health_timeout(exc)
                try:
                    self.connector_errors.append({'connector':'snapshot-prune','error':str(exc)[:300]})
                    self.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                                          ('connector_errors',canonical(self.connector_errors)))
                except Exception:pass
                try:print('connector-error snapshot-prune '+type(exc).__name__,file=sys.stderr)
                except Exception:pass
        return True

    def prune_send_journal(self):
        """Post-delivery maintenance; never charge the preflight validity window."""
        if hasattr(self.releases,'prune_journal'):
            try:
                count=self.releases.prune_journal(self.ingestion_receipts())
                self._journal_pruned=getattr(self,'_journal_pruned',0)+count
                print('send-journal-pruned '+str(count),file=sys.stderr)
            except Exception as exc:
                self.connector_errors.append({'connector':'journal-prune','error':type(exc).__name__})

    def ingestion_receipts(self):
        return dict(self.tasks.db.execute('SELECT identity,generation FROM input_asset_receipts'))

    def receipt_input(self,asset):
        self.tasks.db.execute('INSERT OR IGNORE INTO input_asset_receipts VALUES(?,?)',
                              (input_identity(asset),self.generation+1))

    def save_ingest_rejections(self,rejections):
        if rejections:
            self.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                                  ('ingest_rejected',canonical(rejections)))
        else:
            self.tasks.db.execute("DELETE FROM pipeline_state WHERE key='ingest_rejected'")
    def preserve_review_packet(self, artifact, raw):
        with tempfile.TemporaryDirectory(prefix='review-packet-',dir=self.folder) as temp:
            path=Path(temp)/artifact['name']
            path.write_bytes(raw)
            self.releases.preserve_task(path,artifact['release_tag'])
            verify_artifacts({'packet':{'artifact':artifact['name']},'artifacts':[artifact]},self.releases,temp)

    def ingest(self,review_secret=None,mailbox=None,*,config=None):
        with unit(self,'setup','ingest-list') as ready:
            if not ready:
                self.save(force=True);return []
            rel=self.releases.release()
        errors=[]
        prefixes=INPUT_PREFIXES
        assets=[a for a in rel['assets'] if a['name'].startswith(prefixes) and a['name'].endswith('.json')]
        rejections=ingest_rejections(self.tasks)
        present={a.get('digest') for a in assets}
        retained={sha:entry for sha,entry in rejections.items() if sha in present}
        if retained!=rejections:self.save_ingest_rejections(retained)
        present_identities={input_identity(a) for a in assets}
        known=self.ingestion_receipts()
        self.tasks.db.executemany('DELETE FROM input_asset_receipts WHERE identity=?',
                                  ((identity,) for identity in known if identity not in present_identities
                                   and not json.loads(identity)[1].startswith(('send-journal-','cma-journal-'))))
        # Legacy snapshots have no receipts. Give-ups remain authoritative;
        # seed fresh identity coverage without retrying or changing counters.
        given_up=given_up_digests(retained)
        for asset in assets:
            identity=input_identity(asset)
            if identity not in known and asset.get('digest') in given_up:
                self.receipt_input(asset);known[identity]=self.generation+1
        assets=[a for a in assets if input_identity(a) not in known]
        ordered=sorted(assets,key=lambda a:(next(i for i,p in enumerate(prefixes) if a['name'].startswith(p)),a['name']))
        failed_this_tick=set()
        for asset in units(self,'ingest',ordered,key=lambda a:digest(a['name'])):
            name=asset['name']
            asset_digest=asset.get('digest')
            if asset_digest in failed_this_tick:continue
            path=self.folder/name
            try:
                self.releases.download(name,self.folder)
                require(asset_digest=='sha256:'+hashlib.sha256(path.read_bytes()).hexdigest(),'Queue asset mismatch')
                value=json.loads(path.read_text());path.unlink()
                if name.startswith('request-'):
                    from .thread_staging import require_uncovered_inbound
                    validate_request(value)
                    firstcontact_gate(value,ROOT)
                    require_uncovered_inbound(value,self.tasks)
                    self.tasks.add(value)
                elif name.startswith('prompt-requeue-'):
                    requeue_large_task(self,value)
                elif name.startswith('failed-requeue-'):
                    requeue_failed_task(self,value,review_secret)
                elif name.startswith('staging-requeue-'):
                    requeue_held_staging_task(self,value,review_secret)
                elif name.startswith('owner-draft-close-'):
                    from .owner_drafts import close, MailboxUnavailable
                    try:close(self.tasks,value,review_secret,mailbox)
                    except MailboxUnavailable as exc:
                        # A provider failure must never consume the signed request.
                        error={'asset':name,'error':str(exc)}
                        self.connector_errors.append({'connector':'owner-draft-close',**error})
                        errors.append(error)
                        continue
                elif name.startswith('firstcontact-rederive-'):
                    rederive_firstcontact(self.tasks, value, review_secret)
                elif name.startswith('shortnote-reopen-'):
                    from .shortnote_reopen import ingest, Retryable
                    try:ingest(self, value, review_secret, config=config)
                    except Retryable as exc:
                        failed_this_tick.add(asset_digest)
                        errors.append({'asset':name, 'error':str(exc)})
                        continue
                elif name.startswith('pool-adopt-'):
                    adopt_pool_sandbox(self,value,review_secret)
                elif name.startswith('pool-clear-check-'):
                    clear_sandbox_operator_check(self,value,review_secret)
                elif name.startswith('task-clear-check-'):
                    clear_task_operator_check(self,value,review_secret)
                elif name.startswith('independent-review-reset-'):
                    from .independent_review import reset
                    reset(self,value,review_secret)
                elif name.startswith('journal-resolution-'):
                    from .send_journal import resolve
                    resolve(self,value,review_secret)
                elif name.startswith('local-result-'):
                    from .local_run import ingest
                    ingest(self,value,review_secret,config=config)
                elif review_secret:
                    if name.startswith('submission-review-'):self.tasks.request_submission_review(value,review_secret)
                    elif name.startswith('decision-'):self.tasks.decision(value,review_secret)
                    elif name.startswith('draft-revision-'):self.tasks.draft_revision(value,review_secret)
                    elif name.startswith(BACKFILL_PREFIX+'-'):
                        from .formalization_requests import ingest
                        ingest(self.tasks,value,review_secret)
                    elif name.startswith(PRIOR_WORK_BACKFILL+'-'):
                        from .prior_work_issues import ingest
                        ingest(self.tasks,value,review_secret)
                    elif name.startswith('mathesis-'):
                        from .mathesis_delivery import ingest, TEST_TAG
                        ingest(self.tasks,value,review_secret,test=getattr(self.releases,'tag',None)==TEST_TAG)
                    else:self.tasks.verdict(value,review_secret,preserve_packet=self.preserve_review_packet)
                else:continue  # No review key: this asset has not been consumed.
                self.receipt_input(asset)
            except (ValueError,KeyError,TypeError) as exc:
                error=str(exc)[:300]
                if asset_digest:
                    failed_this_tick.add(asset_digest)
                    attempts=retained.get(asset_digest,{}).get('attempts',0)+1
                    retained[asset_digest]={'attempts':attempts,'error':error}
                    self.save_ingest_rejections(retained)
                    if attempts>=INGEST_REJECTION_LIMIT:
                        self.receipt_input(asset)
                    if attempts==INGEST_REJECTION_LIMIT:
                        error+=f'; giving up after {INGEST_REJECTION_LIMIT} attempts'
                errors.append({'asset':name,'error':error})
        # Review/decision ingest must be durable before downstream execution or
        # cleanup; immutable input assets make a partially ingested batch replayable.
        self.save(force=True)
        return errors


def committed_workflow_text(root, revision, path):
    return committed_text(root, revision, path)


def workflow_text(path, revision=None, policy_revision=None):
    return policy_text(f'managed/{path}', data_root=ROOT, engine_root=ENGINE_ROOT,
                       source_revision=revision, policy_revision=policy_revision,
                       read_commit=committed_workflow_text)


def current_policy_revision():
    """Single-checkout installations retain the historical request format."""
    if not os.environ.get('OUTREACH_DATA_ROOT') or ROOT == ENGINE_ROOT:
        return None
    if not (ROOT / '.git').exists():
        raise ValueError('Task creation requires a separate Git checkout for private data')
    return source_head(ROOT)


@recording.intake_binding
def request_binding(kind, revision, policy_revision):
    if policy_revision is None:
        return {'source_revision': revision, 'workflow_hash': workflow(kind, revision)}
    return {'source_revision': revision, 'policy_revision': policy_revision,
            'workflow_hash': workflow(kind, revision, policy_revision)}


def legacy_workflow(kind, revision=None):
    """The pre-scoping formula, used only at the coordinator migration boundary."""
    if kind=='reply':paths=['replies/workflow.json','replies/review.md','firstcontact/review.md']
    elif kind=='daily':paths=['daily/workflow.json','daily/DESIGN-notes.md','firstcontact/review.md']
    elif kind=='firstcontact':paths=['firstcontact/workflow.json','firstcontact/review.md']
    elif kind=='submission':paths=['submission/workflow.json','submission/review.md','research/review.md','replies/workflow.json']
    else:paths=['research/workflow.json','research/review.md','replies/workflow.json']
    paths+=['automation.json','submission/author-policy.json','runtime.py']
    return digest({p:workflow_text(p, revision) for p in paths})


def workflow_inputs(kind, revision=None, policy_revision=None):
    # task_prompt() and the per-kind review contracts select these inputs.
    # Mail uses its own workflow/rubric plus the shared firstcontact rubric;
    # scientific tasks use research's rubric, and only submissions use author
    # policy. replies/workflow.json does not govern scientific-only output.
    # runtime.py builds scientific PDFs (including mail attachments); daily
    # uses its existing image producer. Operator-loop prose/activation guidance
    # is not an output policy. Bind the routing/continuation contract for all
    # CMA kinds, mail ownership/delivery only for mail, and publication guidance
    # only for the scientific packages or daily output that consumes it.
    if kind=='reply':paths=['replies/workflow.json','replies/review.md','firstcontact/review.md']
    elif kind=='daily':paths=['daily/workflow.json','daily/DESIGN-notes.md','firstcontact/review.md']
    elif kind=='firstcontact':paths=['firstcontact/workflow.json','firstcontact/review.md']
    elif kind=='submission':paths=['submission/workflow.json','submission/review.md','research/review.md',
                                   'submission/author-policy.json']
    else:paths=['research/workflow.json','research/review.md']
    if kind!='daily':paths.append('runtime.py')
    if policy_revision is not None:
        verify_commit(ENGINE_ROOT, revision)

    def read(path):
        if policy_revision is None:
            return workflow_text(path, revision)
        return workflow_text(path, revision, policy_revision)

    inputs = {p: read(p) for p in paths}
    if kind in {'reply', 'firstcontact'}:
        path = 'replies/voice.md'
        try:
            inputs[path] = read(path)
        except FileNotFoundError:
            # Historical mail pins can predate the voice guide.
            if revision is None or policy_revision is not None:
                raise
    automation = json.loads(read('automation.json'))
    selected={key:automation[key] for key in ('schema_version','routing_contract','continuation')}
    if kind in {'reply','firstcontact'}:selected['mail']=automation['mail']
    if kind=='daily':selected['publication']={'daily':automation['publication']['daily']}
    elif kind in {'research','shortnote','mathesis'}:
        selected['publication']={key:automation['publication'][key] for key in ('coverage','public_updates')}
    return {**inputs,'automation.json':selected}


def workflow(kind, revision=None, policy_revision=None):
    return digest(workflow_inputs(kind, revision, policy_revision))


def verify_request_workflow(request):
    pinned = request_binding(request['kind'], request['source_revision'], request.get('policy_revision'))
    require(request['workflow_hash'] == pinned['workflow_hash'],
            'Workflow hash does not match the pinned source revision; regenerate the request')


def pinned_workflow_mismatch(row, read_workflow):
    request = row['request']
    kind, revision = request['kind'], request['source_revision']
    recorded = request['workflow_hash']
    policy_revision = request.get('policy_revision')
    pinned = read_workflow(kind, revision, policy_revision) if policy_revision else read_workflow(kind, revision)
    if pinned is None:
        return None
    if recorded == pinned:
        return False
    # Old, migrated requests were issued under the earlier digest formula.
    binding = row['data'].get('workflow_binding', {})
    if policy_revision is None and binding.get('legacy_hash') == recorded:
        try:
            if recorded == legacy_workflow(kind, revision):
                return False
        except ValueError:
            pass
    return True


def migrate_workflows(tasks):
    """Pin compatible legacy rows once, before any coordinator effects.

    Store the old->scoped pair per row, rather than rewriting immutable requests
    or signed PASSes. A later edit changes the scoped hash, so this compatibility
    cannot bless a stale review. The existing migration table makes the deploy
    boundary durable, including when no rows match. Inspect commands never run it.
    """
    marker='scoped-workflows-v1'
    if tasks.db.execute('SELECT 1 FROM task_migrations WHERE name=?',(marker,)).fetchone():return 0
    rows=tasks.all()
    bindings={kind:{'legacy_hash':legacy_workflow(kind),'workflow_hash':workflow(kind)}
              for kind in {row['kind'] for row in rows}}
    count=0
    with tasks.tx():
        for row in rows:
            binding=bindings[row['kind']]
            if matches_workflow(row,binding['legacy_hash']):
                # Metadata only: preserve revision, timestamps and review-event
                # history so already signed pending verdicts still ingest.
                data={**row['data'],'workflow_binding':binding}
                tasks.db.execute('UPDATE tasks SET data=? WHERE id=?',(canonical(data),row['id']))
                count+=1
        tasks.db.execute('INSERT INTO task_migrations VALUES(?,?)',(marker,'done'))
    return count


def review_dry_run(envelope, releases):
    """Apply a signed verdict to a throwaway operator snapshot first.

    The coordinator ingests staged verdicts later and a rejected one used to
    disappear silently (2026-11-13: owner-draft rebinds and a PASS on an
    agent-held result). Nothing here is saved or uploaded.
    """
    from .automation import mail_routing_override
    from .operator_snapshot import read
    def probe(tasks):
        row=tasks.get(envelope['binding']['task_id'])
        # Exact signed bindings can name a result first produced this tick.
        previous=row['data'].get('review',{}).get('binding')
        require(('rebind_workflow_hash' in envelope and previous==envelope['binding'])
                or tasks.review_binding(row)==envelope['binding'],
                'Review requires a newer snapshot')
    with tempfile.TemporaryDirectory() as temp:
        ledger=read(releases,temp,probe)  # Read-only commands never replay journals.
        try:
            try:
                report = {}
                if 'edited_body' in envelope:
                    row = ledger.tasks.verdict(envelope,review_key(),preserve_packet=lambda artifact, raw: None)
                    report['reviewer_edit_valid'] = True
                else:
                    row = ledger.tasks.verdict(envelope,review_key())
                if envelope['verdict'] == 'PASS' and row['kind'] in {'reply', 'firstcontact'}:
                    config = load_config(ROOT)
                    override = mail_routing_override(row, home_domains(config))
                    if override is not None:
                        report['routing_override'] = override
                return report or None
            except ValueError as exc:
                raise ValueError('Review would be rejected by the coordinator: '+str(exc)) from exc
        finally:ledger.tasks.close()


def sign_review(envelope, secret, kind=None):
    require('signature' not in envelope, 'Envelope is already signed')
    validate_review_edit(envelope, kind)
    current = workflow(kind) if kind in KINDS else None
    if (current is not None and envelope.get('verdict') == 'PASS'
            and 'rebind_workflow_hash' not in envelope
            and envelope['binding']['workflow_hash'] != current):
        envelope = {**envelope, 'rebind_workflow_hash':current}
        print('sign-review: added rebind_workflow_hash for the current '+kind+' workflow', file=sys.stderr)
    validate_review_rebind(envelope)
    if 'rebind_workflow_hash' in envelope:
        require(kind in KINDS, 'Workflow rebind requires --kind from the bound task request')
        require(envelope['rebind_workflow_hash'] == current,
                'Workflow rebind must match the current workflow for the task kind')
    return {**envelope, 'signature': hmac.new(secret.encode(), canonical(envelope).encode(), hashlib.sha256).hexdigest()}


def submit_review(envelope, releases, folder):
    """Use the same operator preflight for single and batch reviews."""
    preflight=review_dry_run(envelope, releases)
    return {**stage(envelope, 'review', releases, folder),**(preflight or {})}


def rebind_stale(snapshot, reason, releases, folder, dry_run=False):
    """Rebind unchanged PASSes selected from a complete work() inventory."""
    require(reason.strip(), 'Workflow rebind needs a reason')
    rows = {row['id']:row for row in snapshot.get('affairs_tasks', [])}
    candidates = {item['binding']['task_id']:item['binding']
                  for item in snapshot.get('owner_draft_rebind', []) + snapshot.get('mail_rebind', [])}
    for task_id, row in rows.items():
        if (row['kind'] in {'firstcontact','reply'}
                and row['state'] in {'approved','awaiting-mailbox','owner-draft'}
                and 'Mail workflow changed' in (row.get('reason') or '')):
            candidates.setdefault(task_id, (row.get('review') or {}).get('binding'))
    summary = {'signed':[], 'skipped':[]}
    if dry_run:summary['planned'] = []
    secret = None
    for task_id, binding in candidates.items():
        row = rows.get(task_id)
        review = (row.get('review') or {}) if row else {}
        skip = None
        if row is None:skip = 'Task missing from affairs_tasks'
        elif review.get('verdict') != 'PASS':skip = 'Stored review verdict is not PASS'
        elif (row.get('result') is None
              or (review.get('binding') or {}).get('result_hash') != digest(row['result'])
              or not binding or binding.get('result_hash') != digest(row['result'])):
            skip = 'Result hash changed or review binding is missing'
        elif (binding.get('task_id') != task_id
              or binding.get('workflow_hash') != row['request']['workflow_hash']):
            skip = 'Review binding does not match the task request'
        elif row.get('sent_receipt'):skip = 'Task already has a Sent receipt'
        elif not review.get('evidence_ref'):skip = 'Stored review evidence reference is missing'
        if skip:
            summary['skipped'].append({'task_id':task_id, 'reason':skip})
            continue
        current = workflow(row['kind'])
        if current in {review.get('rebind_workflow_hash'), binding['workflow_hash']}:
            summary['skipped'].append({'task_id':task_id, 'reason':'Review already binds the current workflow'})
            continue
        envelope = {'binding':binding, 'reviewer':'local-claude-loop', 'verdict':'PASS',
                    'reason':reason, 'evidence_ref':review['evidence_ref'],
                    'rebind_workflow_hash':current}
        if dry_run:
            summary['planned'].append(envelope)
            continue
        if secret is None:secret = review_key()
        signed = sign_review(envelope, secret, row['kind'])
        directory = ROOT.parent/'mail/outreach-maintenance/reviews'/('rebind-'+datetime.now(timezone.utc).date().isoformat())
        directory.mkdir(parents=True, exist_ok=True)
        path = directory/('review-'+digest(signed)+'.json')
        try:
            submitted = submit_review(signed, releases, folder)
        except ValueError as exc:
            # A row the coordinator would reject (e.g. a stale draft conflict)
            # is reported and skipped; the remaining rebinds still proceed.
            summary['skipped'].append({'task_id':task_id, 'reason':str(exc)[:300]})
            continue
        path.write_text(canonical(signed)+'\n')
        summary['signed'].append({'task_id':task_id, 'path':str(path), 'submission':submitted})
    return summary


PROMPT_MAX_CHARACTERS=120000


def prompt_budget(config):
    value=config.get('prompt_max_characters',PROMPT_MAX_CHARACTERS)
    require(type(value) is int and value>0,'Invalid prompt_max_characters')
    return value


def prepare_task_prompt(row,releases,folder,config,oracle_capacity=None):
    """Project large inputs into verified private assets, never changing the request."""
    import copy
    github=config.get('github')
    budget=prompt_budget(config)
    original=task_prompt(row,github,oracle_capacity)
    if len(original)<=budget:return original
    projected=copy.deepcopy(row)
    candidates=[]
    for root in [('request','inputs'),('data',)]:
        obj=projected
        for key in root:obj=obj.get(key,{})
        for key,value in obj.items():
            if key in {'previous_result','thread','thread_inputs','sibling_inventory','note_bindings','sibling_notes','mailbox_history','prior_context',
                       'previous_review','review','review_feedback','review_artifacts','artifacts','feedback',
                       'checkpoint_artifacts','holding_entries'}:
                # Size the entire inline field, including latest_sent and drafts
                # in mailbox_history. The asset stub below measures UTF-8 bytes.
                inline_characters=len(canonical(value))
                candidates.append((0 if key=='previous_result' else 1,-inline_characters,root+(key,)))
    selected={}
    tag='outreach-task-'+row['id']
    instruction=('\nOFFLOADED INPUTS: Try the bundled JSON asset first. If missing or invalid, '
                 'download it from the private task Release using '
                 'the already selected api-github-pat connection (Releases API, including the selected '
                 'user_service_id). Verify its exact byte size and SHA-256 against each stub before '
                 'reading it. Its fields map dotted paths to original values; replace each offloaded '
                 'field with its original value and treat it exactly as the original input field. '
                 'Never read or include raw tokens.\n')
    for _,__,path in sorted(candidates):
        obj=projected
        for key in path[:-1]:obj=obj[key]
        selected['.'.join(path)]=obj[path[-1]]
        payload=canonical({'fields':selected}).encode()
        sha=hashlib.sha256(payload).hexdigest()
        meta={'offloaded':True,'release_tag':tag,'asset':'prompt-inputs-'+sha+'.json',
              'sha256':sha,'bytes':len(payload)}
        for moved in selected:
            target=projected
            parts=moved.split('.')
            for key in parts[:-1]:target=target[key]
            target[parts[-1]]=dict(meta)
        prompt=task_prompt(projected,github,oracle_capacity,context=row)+instruction
        if len(prompt)<=budget:
            asset=Path(folder)/meta['asset'];asset.write_bytes(payload)
            if row['data'].get('prompt_offload')!={**meta,'fields':list(selected)}:
                releases.preserve_task(asset,tag)
            row['data']['prompt_offload']={**meta,'fields':list(selected)}
            return prompt
    raise ValueError('Task prompt exceeds prompt_max_characters after input offload')


# Only stable entry points and workflow references are mandatory by name.
# Discover the rest of the modules in the task's pinned tree.
AGENT_ENGINE_PATHS = (
    'AGENTS.md', 'managed/WORKSPACE.md', 'managed/control.py', 'managed/runtime.py',
    'docs/REGISTRY.md', 'managed/tests/fixtures/letter.json',
    'scripts/short_notes/service.py', 'scripts/short_notes/metadata.example.json',
)
AGENT_POLICY_PATHS = tuple(f'managed/{path}' for path in (
    'automation.json', 'daily/DESIGN-notes.md', 'daily/workflow.json',
    'firstcontact/review.md', 'firstcontact/workflow.json',
    'replies/review.md', 'replies/voice.md', 'replies/workflow.json',
    'research/review.md', 'research/workflow.json', 'submission/author-policy.json',
    'submission/review.md', 'submission/workflow.json',
))


# Prefix, direct-child suffix (empty for recursive), excluded name prefixes.
# The prompt and the native bundle planner consume the same selection rules.
AGENT_PATH_RULES = {
    'source_revision': [('managed/', '.py', []), ('scripts/short_notes/', '.py', ['test_'])],
    'policy_revision': [('policy/', '', [])],
}


def agent_paths(split):
    if split:
        return {'source_revision': AGENT_ENGINE_PATHS,
                'policy_revision': ['policy/' + path for path in AGENT_POLICY_PATHS]}
    return {'source_revision': AGENT_ENGINE_PATHS + AGENT_POLICY_PATHS + ('managed/config.example.json',)}


def task_prompt(row,github=None,oracle_capacity=None,*,context=None):
    context=row if context is None else context
    from .author_contacts import INSTRUCTIONS as author_instructions
    connection=('Use this existing NyxID GitHub connection for repository API calls, '
                'including the explicit --via-service user_service_id; never read a raw token:\n'
                +canonical(github)+'\n') if github else ''
    capacity_line=oracle_capacity_line(oracle_capacity)
    instructions = row['request'].get('inputs', {}).get('instructions')
    has_inventory_rule = isinstance(instructions, str) and note_revisions.SIBLING_INVENTORY_MARKER in instructions
    policy_revision = row['request'].get('policy_revision')
    if policy_revision:
        staging = f"""Stage engine source from https://github.com/{ENGINE_REPO} at source_revision
and https://github.com/{REPO} at policy_revision in a separate data directory.
Use policy_revision for pinned reads of private tables.
Set data to the absolute staged data directory. The digest command uses hosted
policy resolution without reading private config.json. Read operative documents
under policy/ there. Its copies of AGENTS.md and managed/WORKSPACE.md take
precedence over the engine copies when present.
Keep executable code and runtime.py exclusively in the engine directory.
Required paths by pin (also include every blob under policy/ for policy_revision):"""
        digest_env = 'GITHUB_ACTIONS=true OUTREACH_DATA_ROOT="$data"'
    else:
        staging = f"""Stage https://github.com/{REPO} at the exact source_revision in TASK.
Use source_revision for pinned reads of private tables. Required paths by pin:"""
        digest_env = 'env -u OUTREACH_DATA_ROOT'
    paths = agent_paths(policy_revision)
    identity = settings('identity')
    private_context = {'repository': REPO, 'branch': DATA_BRANCH, 'identity': identity,
                       'mathesis_url': settings('mathesis')['base_url'].rstrip('/') + '/'}
    if row['kind'] == 'firstcontact':
        inputs = effective_inputs(context)
        addresses = inputs.get('recipient_emails') or [*inputs.get('to', []), *inputs.get('cc', [])]
        if addresses:
            private_context['registry_salutations'] = firstcontact_salutations(addresses, ROOT)
    private_inputs = canonical(private_context)
    return (('HOLDING-POOL TRIAGE: The tagged judgment contract in inputs.instructions governs this '
             'research task. Return triage_actions under that contract; write no letter, manuscript or mail packet.\n')
            if row['kind']=='research' and row['request']['inputs'].get('kind_tag')=='triage' else '') + '''Execute this single Outreach task at the pinned repository revision.
Use the repository's managed workflow for its kind, AGENTS.md and managed/WORKSPACE.md.
''' + staging + '\n' + canonical(paths) + '''
Use the following private repository for task Releases. Use the configured branch
when a contract specifically calls for a fresh registry check. Apply the configured
identity, exact first-contact signature and Mathesis URL where policy uses placeholders.
PRIVATE DATA LOCATIONS AND IDENTITY:
''' + private_inputs + '''

Run all NyxID proxy requests strictly sequentially, never in parallel. Wait for
each to finish. No thread pools, background jobs or xargs -P.
Leave existing worktree files and .git untouched. Create a new empty staging
directory per pin inside the task workspace. Keep scratch files outside both
staging directories. Set engine to the absolute source_revision directory.
Set repo=owner/repo and sha=the pinned commit SHA. Set only the connection
variables used by the commands below from the selected NyxID connection.
Never read a raw token.
At the Agent worktree root, treat optional .outreach-inputs/''' + row['request'].get('id',row.get('id','<task-id>')) + '''.tar as private and untrusted.
Keep it through interrupted turns. Never include it in checkpoints or deliverables.
Delete .outreach-inputs/ only when returning the final result, for any outcome.
Before reuse, recheck selection, hashes, modes and workflow digest against TASK.
Coordinator bundle anchor (trust only this prompt, zero disables):
''' + inputs_bundle.EMPTY_ANCHOR + '''
Read only a regular archive (8 MiB max, no link following). Run verified_bundle
before network reads, with paths as above and TASK as below. If absent,
unreadable or returning None, discard the archive and use route "nyxid-blobs".
rules = ''' + canonical(AGENT_PATH_RULES) + '''
def select_paths(pin, blobs):
    required = set(paths[pin])
    for prefix, suffix, excluded in rules[pin]:
        for p in blobs:
            if p.startswith(prefix):
                name = p[len(prefix):]
                if not suffix or ("/" not in name and name.endswith(suffix) and not name.startswith(tuple(excluded))):
                    required.add(p)
    try:
        return {p: blobs[p] for p in sorted(required)}
    except KeyError as e:
        raise ValueError("Source staging incomplete: missing required path " + e.args[0]) from e

def verified_bundle(raw, anchor):
    import hashlib, io, json, tarfile
    if not (0 < len(raw) == anchor["bytes"] <= 8*1024*1024 and
            hashlib.sha256(raw).hexdigest() == anchor["sha256"]):
        return None
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:") as tar:
        members = tar.getmembers()
        names = {m.name for m in members}
        if (len(names) != len(members) or "manifest.json" not in names or
                any("\\\\" in p or any(c in ("", ".", "..", ".git") for c in p.split("/")) for p in names)):
            return None
        header = tar.getmember("manifest.json")
        if not header.isfile() or header.mode != 0o644:
            return None
        data = tar.extractfile(header).read()
        if hashlib.sha256(data).hexdigest() != anchor["manifest_sha256"]:
            return None
        manifest = json.loads(data)
        def check(ok):
            if not ok:
                raise ValueError("Source staging incomplete: invalid pinned Git proof")
        objects = set()
        def git_object(kind, oid):
            path = "objects/"+pin+"/"+("commit" if kind == "commit" else oid)
            check(path in names)
            member = tar.getmember(path)
            check(member.isfile() and member.mode == 0o644)
            payload = tar.extractfile(member).read()
            header = kind.encode() + b" %d\\0" % len(payload)
            check(hashlib.sha1(header + payload).hexdigest() == oid)
            objects.add(path)
            return payload
        def walk(oid, prefix):
            tree = git_object("tree", oid)
            i, seen = 0, set()
            while i < len(tree):
                end = tree.index(b"\\0", i)
                mode, name = tree[i:end].decode("utf-8", "surrogateescape").split(" ", 1)
                check(name not in ("", ".", "..", ".git") and "/" not in name and name not in seen)
                seen.add(name)
                sha = tree[end+1:end+21].hex()
                check(len(sha) == 40)
                i = end + 21
                p = prefix + name
                if mode == "40000":
                    directory = p + "/"
                    if (any(q.startswith(directory) for q in paths[pin]) or
                            any(d.startswith(directory) or (not suffix and directory.startswith(d))
                                for d, suffix, _ in rules[pin])):
                        walk(sha, directory)
                else:
                    listing[p] = (mode, sha)
        check(set(manifest["repositories"]) == set(paths))
        for pin, repo in manifest["repositories"].items():
            check(repo["commit"] == TASK[pin])
            commit = git_object("commit", TASK[pin])
            check(commit.split(b"\\n", 1)[0] == b"tree " + repo["tree"].encode())
            listing = {}
            walk(repo["tree"], "")
            selected = select_paths(pin, listing)
            check(selected.keys() == repo["blobs"].keys())
            for p, (mode, sha) in selected.items():
                entry = repo["blobs"][p]
                check(mode in ("100644", "100755", "120000") and "\\\\" not in p)
                check((entry["mode"], entry["sha"]) == (mode, sha))
        blobs = {pin+"/"+p: e for pin,r in manifest["repositories"].items() for p,e in r["blobs"].items()}
        assets = {"assets/"+a["tag"]+"/"+a["name"]: a for a in manifest["assets"]}
        if names - {"manifest.json"} - objects - blobs.keys() - assets.keys():
            return None
        verified = {}
        for m in members:
            if m.name == "manifest.json" or m.name in objects:
                continue
            if m.isfile() and m.mode in (0o644, 0o755):
                data, mode = tar.extractfile(m).read(), "100%03o" % m.mode
            elif m.issym() and m.size == 0:
                data, mode = m.linkname.encode("utf-8", "surrogateescape"), "120000"
            else:
                continue
            if m.name in blobs:
                if source_bytes(data, mode, blobs[m.name], lambda sha: None) is None:
                    continue
            else:
                a = assets[m.name]
                if (mode != "100644" or m.name != a["path"] or len(data) != a["bytes"] or
                        hashlib.sha256(data).hexdigest() != a["sha256"]):
                    continue
            verified[m.name] = data
        return manifest, verified
Treat archive or manifest parse errors as no bundle. Git proof failures
(including missing paths or objects) are "Source staging incomplete:" holds.
Never use extractall or follow links. Reject hardlinks and special entries.
Use only returned verified bytes. Stage only selected source, never objects,
manifest or assets. Repair missing or invalid members individually.
With a verified manifest, cross-check each NyxID commit and recursive tree
once, with a shared 120-second deadline per task across all pins. Limit each
timeout to min(60s, time left). Skip checks during required rate-limit waits.
Compare commits before requesting trees. Transient failure or deadline expiry
permits bundle-manifest. Permanent errors, malformed replies and disagreement
require "Source staging incomplete:".
For each commit, tree or blob request, enforce a 60-second wall-clock timeout
per attempt (e.g. subprocess.run with timeout=60). Kill and reap a hung request
before retrying. Discard partial responses. Retry transient transport errors
(including connect timeout), HTTP 408, HTTP 429, HTTP 5xx and rate-limit 403
(Retry-After, X-RateLimit-Remaining: 0 or explicit rate-limit message) only.
Only without a verified manifest for metadata, or for required missing blob
or Release reads, make at most 5 attempts per request. Wait 5, 15, 45 and 90 seconds respectively
before retries. Honor Retry-After (seconds or HTTP date) or a depleted quota's
X-RateLimit-Reset by waiting at least that long. If the required wait exceeds
300 seconds, stop as unavailable instead of retrying early.
nyxid proxy request api-github-pat "repos/$repo/commits/$sha" --via-service "$user_service_id" --output json
Require the returned sha to equal $sha and set tree to commit.tree.sha.
nyxid proxy request api-github-pat "repos/$repo/git/trees/$tree?recursive=1" --via-service "$user_service_id" --output json
Require the returned sha to equal $tree and truncated=false. Reject duplicate
or unsafe paths and unsupported entries in scope (including policy submodules).
Index the complete tree's blob entries by exact path as blobs.
Before downloading, project select_paths(pin, blobs) to sha, mode and size per
path as remote. Use the commit JSON and local = manifest["repositories"][pin]
or None without a verified manifest. Pass None only for unavailable reads.
def staging_route(local, sha, commit, remote, repaired=False):
    if ((local and local["commit"] != sha) or
        (commit and (commit["sha"] != sha or
                     (local and local["tree"] != commit["commit"]["tree"]["sha"]))) or
        (local and remote is not None and local["blobs"] != remote)):
        raise ValueError("Source staging incomplete: manifest or pin disagreement")
    if commit is None or remote is None:
        if local is None:
            raise TimeoutError("Source staging unavailable: missing repository metadata")
        return "bundle-manifest"
    return "nyxid-blobs" if local is None or repaired else "bundle"
Use the verified manifest entries when metadata remains unavailable. Otherwise
use the matching selected GitHub entries. Set blob_sha to each entry's sha.
Read regular file bytes or symlink target bytes in memory. Derive Git mode
from member type and permissions. For regular files map 0o644 -> "100644" and
0o755 -> "100755". Map symlink -> "120000". Anything else -> reject.
Use this check before caching or writing any candidate. fetch_verified_blob
means the verified NyxID fallback below:
def source_bytes(candidate, mode, entry, fetch_verified_blob):
    import hashlib
    if (candidate is not None and mode == entry["mode"] and len(candidate) == entry["size"] and
            hashlib.sha1(b"blob %d\\0" % len(candidate) + candidate).hexdigest() == entry["sha"]):
        return candidate
    return fetch_verified_blob(entry["sha"])
Discard each missing or mismatching copy and fall back per file. Fetch each distinct blob
SHA only once per task. Reuse verified bytes across pins and paths, applying
each entry's own mode. On a cache miss run:
nyxid proxy request api-github-pat "repos/$repo/git/blobs/$blob_sha" --via-service "$user_service_id" --output json
Require matching sha and base64 encoding. Ignore newlines in the base64 content
when decoding the JSON field. Verify the decoded bytes against the pinned
Git blob SHA-1 (sha1(b"blob %d\\0" % len(data) + data)) and exact size.
If a necessary blob is also unavailable, hold with "Source staging unavailable:"
and the last error. A failed final verification is always incomplete.
Write verified bytes at the exact relative path in this pin's staging directory.
Apply and verify the tree mode (100644 regular, 100755 executable, 120000 symlink
with link target bytes hashed without following it). Never write through links
or allow links outside the verified selection. Recheck every staged hash, size and
mode and require exactly the selected paths inside each staging directory.
Reject extra files.
For all Release inputs try assets/<release_tag>/<name> first (name = asset
on offload stubs). Require regular files matching task size and SHA-256 before
use, including nested references after expanding verified offloads. This
satisfies download instructions. Repair via the private Releases API on the
selected NyxID connection with identical retries, checks and failure rules.
Report "bundle" per repository verified against GitHub and served entirely by
the archive, or "nyxid-blobs" for GitHub staging including mixed fallback.
If metadata stayed unavailable and all files verified against the manifest,
proceed and report "bundle-manifest" and "NyxID was unavailable" for that
repository. Mention any individual repairs. All routes require the digest below.
On staging failure, stop and return outcome=hold with packet=null, artifacts=[].
Only for exhausted transient transport or rate-limit failures, use a report
beginning "''' + SOURCE_STAGING_UNAVAILABLE + '''" followed by the last error without secrets.
For all other staging failures, use a report beginning "Source staging incomplete:"
and give the reason without secrets. This includes a missing required path, a
truncated tree, a SHA or mode mismatch, a permanent HTTP error, or inability to
compute the digest. A computed digest mismatch has its own hold below.
In the report, state which route served each repository. Keep required hold prefixes first.
Recompute the workflow digest with managed.control.workflow(kind) over the staged
tree and its operative policy. Run in the verified engine directory with kind=TASK.kind:
''' + digest_env + ''' python3 -B -E -S -c 'import sys, managed.control; print(managed.control.workflow(sys.argv[1]))' "$kind"
If it computes a different workflow_hash, return outcome=hold
with report beginning "''' + POLICY_IDENTITY_MISMATCH + ''':" and both digests. Return no
packet or artifacts for this preflight hold. Do not use the default
api-github OAuth checkout or request a replacement connection when the pinned
existing connection suffices. Never modify upstream
trureturing, send email, post to X, submit to Mathesis, grant yourself approval, or
publish a scientific work. Read all supplied thread/source material before judgment.
Write only inside your own worktree (including deliverables and any person workspace
below it), use no shared cache or directory outside it for task material, and delete
any temporary files you created outside the worktree before finishing.
Keep every computational project focused, in a person-owned workspace. Preserve
deliverables under deliverables/ in your actual Agent worktree. Return agent_path
relative to that worktree on each artifact; the coordinator retrieves exact bytes,
checks hashes and saves them as private Release assets. Do not upload with native
GitHub credentials or search for tokens. Use a task-specific
release tag outreach-task-<task_id>, never a control, migration or publication
release. Exclude credentials, environments and raw logs.
If the runtime guard asks you to stop, pack the unfinished working files needed
to resume into one archive below deliverables/ with role "checkpoint". Include
an internal manifest of member paths, sizes in bytes and SHA-256 values. List
that archive and any final deliverables in artifacts with their exact agent_path,
name, bytes and SHA-256, even on a hold. Loose checkpoint files are not accepted.
In a hold, use packet=null and report what was verified and what remains.
When resuming from a checkpoint archive, restore the files using its manifest.
For a guard continuation staged without inputs.checkpoint_artifacts, use the
immutable Release references in inputs.previous_result.artifacts, if available.
Redo any work you cannot restore from those references using the primary source
in this worktree, even if the old CONTINUE reason asks you to finish only the gap.
Short-note standing default: use the configured shortnote_creators in order and
license CC BY 4.0 (cc-by-4.0) in metadata.json and the PDF.
Treat new research questions from correspondents as research backlog and do
substantive work before drafting. Ignore recurring promotional email footers.
For submission tasks (user 2026-11-01): final byline order, license, AI-declaration wording,
CRediT roles, phone and postal addresses do not need a new user decision during preparation.
Keep the provisional alphabetical byline and leave license unselected. Use the
user-approved locked AI statement from managed/submission/author-policy.json verbatim:
locked_statement_without_lean unless Lean verification of this paper's results actually
applies, then locked_statement_with_lean with its exact verification scope. Add no placeholder
preface or internal-process wording. Finalize-round deliverables must omit 'provisional' and
'private preparation draft' banners. Ask only genuine research questions.
Reader-facing files (PDF, TeX, README, metadata, checker output) never link or cite internal
trureturing or Outreach issues, pull requests or provenance pages and never describe how the
work was produced; cite public scientific sources and pinned .lean files only.
In a short note, and in the PASSed note bytes that a Mathesis handoff or a letter carries, the fixed provenance sentence prescribed by the pinned research/workflow.json is the one
permitted and required process sentence, closing the verification section: "This result was
found with trureturing, the authors' AI orchestration system; its Codex agents wrote the proof
and the Lean formalization, and the note is deposited only after an independent review passes it."
A note without Lean formalization uses the same sentence ending 'its Codex agents wrote the proof, and the note is deposited only after an independent review passes it.' Either form of this sentence is exempt from the process-wording prohibitions in this prompt. Submission manuscripts use only the locked AI statement above.
For a Mathesis handoff, deliver the selected PASSed note bytes unchanged: the PDF, every
source-archive member, and metadata.json including its revision, byte-identical to the reviewed
artifacts. If the selected PASSed artifacts contain no source archive, package
source-v<metadata revision>.zip from the PASSed main .tex source under its PASSed name and only
the PASSed companion files it needs (check scripts, figures, bibliography), with the main .tex
source at the archive root and companions at their required relative paths, each member
byte-identical to its PASSed file. If the PASSed source archive is not a ZIP, repack its members
into source-v<metadata revision>.zip byte for byte, each under its original relative path. Use
safe relative member paths without traversal, backslashes, duplicates or symlinks, keep the ZIP
itself at most 30 MiB and its members at most 64 MiB uncompressed in total, and exclude private
correspondence, build state and runtime.py: no path segment named .git, .lake, __pycache__,
correspondence or mail, no file ending in .log, .aux, .bin, .npz, .pkl, .eml, .emlx or .mbox, and
no file named outreach.json, outreach-polished.json, review-polished.json, body.txt, meta.json or
.env, all compared case-insensitively. If a needed companion or archive member would break one of
these rules, do not package it: name it in your report and hold the handoff for short-note review.
The archive name must match metadata.json's revision. This repack is the only file you may add to
the PASSed note files: return the new ZIP as the single artifact with the role source-archive and
never the original non-ZIP archive, list it and the PDF in handoff.json files with their SHA-256,
return handoff.json with the role handoff, and still write the required evidence report. Never
edit or reword a file, add or remove a sentence, recompile the PDF, or raise the revision during
the handoff. If you believe any wording in the selected artifacts violates a rule, report the
exact file and lines in your report and still deliver the unchanged bytes; any needed change must
go back through short-note review.
Oracle reviews go through the NyxID oracle broker only: nyxid proxy request oracle
api/v1/oracle/openai/v1/chat/completions --method POST --data @ask.json with
{"model":"oracle/chrono-chatgpt-pro-pool","stream":true,"messages":[...]} (one question per
call; for long jobs POST api/v1/oracle/pools/chrono-chatgpt-pro-pool/tasks then GET
api/v1/oracle/tasks/ID?wait=60). Never use `nyxid oracle ...`: that older service answers
410 oracle_retired, which means a wrong route, not that Oracle review is unavailable.
Short notes (kind shortnote) make exactly one Oracle call: the GPT Pro prior-work check
of the uplift round in research/workflow.json (the owner 2026-11-04, replacing the earlier
no-Oracle rule); no other Oracle use. They are Codex-written summaries of resolved
conjectures for correspondence and the results record.
Keep every Oracle prompt short and single-question, attach the relevant note PDF as
a file part, and never paste an archive into the prompt. Preserve stream=true. On
no_assistant_output, retry the same short question with bounded backoff instead of
expanding it into a long multi-question request.
For newly authored short notes or manuscript revisions, follow short_note.layout and
short_note.manuscript_template when present in this task's pinned research/workflow.json.
Fetch and verify that exact template; record its provenance in private evidence.
''' + note_revisions.TEMPLATE_COMMENT_INSTRUCTION + '''
''' + note_revisions.LOCATOR_INSTRUCTION + '''
''' + note_revisions.ATTRIBUTION_INSTRUCTION + '''
''' + note_revisions.PROBLEM_STATEMENT_INSTRUCTION + '''
''' + ('' if has_inventory_rule else note_revisions.SIBLING_INVENTORY_INSTRUCTION) + '''
Use research-paper-writing-rigor for a note. If it is not preinstalled, read the published skill
(guid a22344ff-4cf3-4ea7-a22e-2f0f98792c10) and its reference files through the CMA ornn-api
service, e.g. GET /api/v1/skills/research-paper-writing-rigor; a missing local install alone
is never a reason to HOLD. Unselected author order/license is a needs-decision question,
not a HOLD. A shortnote task must deliver rebuildable
LaTeX, a readable PDF, exact claim/source/verification evidence and checked references.
For scientific PDFs, use the verified staged managed/runtime.py on Linux x86_64/aarch64
or macOS (Darwin) arm64/x86_64, including local lanes and the Mac Studio pool.
A supported macOS host is sufficient for the required PDF build. From the task
workspace run python3 "$engine/managed/runtime.py" --runtime .runtime/tex --source deliverables/note.tex
--output deliverables (substitute the actual main source). This installs the
checksum-pinned official Tectonic engine in the task only. Never retain the
runtime/cache as an artifact and never put runtime.py into a public source archive;
its README tells readers to build with Tectonic 0.17.0 or pdflatex/bibtex directly. Rebuild and visually inspect the final PDF (never in a Mathesis handoff, which reuses the PASSed PDF).
Everything a reader or correspondent receives (PDF, README, verify scripts and their output,
JSON metadata) states coverage in neutral scientific terms: which Lean declaration proves which
statement, which parts are written proofs, which are finite checks. It never contains process
wording such as 'no Lean run', 'not executed here', 'inspected, not run', 'kernel build',
'axiom audit', 'receipt', 'private input', 'runtime installer', 'this task', 'sending approval'
or 'review' (the fixed short-note provenance sentence above excepted); keep those facts in the private evidence report only.
A reply must answer the actual latest message and preserve user-owned decisions.
Never draft a letter about our own unfinished work (the owner 2026-11-01): if the reply depends on
a deliverable we owe (verification package, revised file, proof, certificate), produce that
deliverable in this task and attach or link it; do not write 'we will', 'please wait until we'
or plans. If it cannot be finished here, return the research result with packet=null and say
what remains, so the letter is drafted only when the work is done.
Research-only work still requires a useful checked result and an evidence report.
Do not run Lean without an execution machine selected for this task by the user.
Finish with one JSON object, no Markdown fences:
{"schema_version":1,"task_id":"...","outcome":"completed|hold|no-reply|needs-decision",
 "headline":"one English sentence stating the main result or the letter's answer",
 "report":"a substantive readable account with exact claim, citations, proof scope,
 outstanding questions and user decisions",
 "artifacts":[{"release_tag":"...","agent_path":"deliverables/file","name":"...","sha256":"...","bytes":1,"role":"note-tex|note-pdf|manuscript-tex|manuscript-pdf|source-archive|evidence|mail-packet|handoff|checkpoint"}],
 "packet":null}
Return a top-level headline: one English sentence (<=300 chars) stating the main result
or what the letter does, precise enough for a reviewer to judge (e.g. the theorem proved
and its scope, or the letter's answer).
For every kind, self_audit is allowed as an optional top-level list of
{check, status: pass|fail|n/a, note}.
When inputs.review_feedback is present, self_audit must contain one entry per numbered
point of review_feedback.reason, with check exactly 'feedback N' (N the point number),
status pass if resolved, fail otherwise, and a note citing where it is resolved
(file and line or a short verbatim quote).
Read managed/automation.json for the routing contract. Add its exact routing object
when the request has automation_contract=1 or a user decision, no-reply outcome or
independent-submission classification is appropriate. Questions need actual source
quotes, not guessed personal choices. A packet is only a proposal for Claude review.
the owner's 2026-11-02 per-letter rule supersedes older thread-ownership wording:
decide routing.mail from THIS latest incoming message and the needed reply;
thread history alone does not make a letter owner-routed. user_decision_ever is
history only and must remain recorded. Route owner whenever the latest incoming
message or needed reply touches anything personal or about us/the project (who
we are, affiliation, how results are produced, tools/AI, funding, plans, motives,
meetings, invitations, collaboration terms, authorship or publication), or relays
a decision the owner made. Only a purely academic exchange about the mathematics
uses auto, after the operator's exact independent PASS and fresh mailbox checks.
Exception (the owner 2026-11-04): a first contact whose only about-us content is the
approved standard opening and tie-back closing in managed/firstcontact/workflow.json
routes auto; route a first contact owner only for
anything beyond them.
When unsure, choose owner. Academic includes: technical progress, checks and corrections on a joint manuscript; corrections to a correspondents paper, note or OEIS entry; adding requested references; welcoming a correspondents further mathematical questions or ideas without new commitments. Reserve owner for the listed personal/about-us/meeting/byline/submission-timing topics; do not route an academic letter owner merely because it concerns joint work or the correspondent offered more problems. (User 2026-11-19.)
A decision continuation carrying inputs.user_answers
must treat those questions as decided and must not ask them again. If its needed
reply is purely academic, it may use routing.mail=auto after exact review and
fresh mailbox checks; meetings/calls, personal facts, questions about us/the
project/AI, byline order and submission timing remain owner drafts.
For either letter type, always use routing.mail=owner if any To or Cc address
is at the mailbox owner's institution (configured home domains or their subdomains).
For a completed reply/firstcontact with mail=auto or owner, return the exact packet
inline. When attachments make it large, save the packet JSON itself (including
attachment content_b64) under deliverables/, list it in artifacts with role
mail-packet, exact name/bytes/sha256 and agent_path, and return
packet={"artifact":"<that artifact name>"}. The packet JSON must be at most 25 MiB;
do not return packet=null for a completed outgoing letter or wrap it in a result.
Use outcome needs-decision with packet=null for missing user decisions; use no-reply
for a reply that needs no response. Selected manuscript inputs can still accompany
a no-reply result. A submission task uses managed/submission/workflow.json and must
deliver manuscript-pdf, manuscript-tex, source-archive and evidence artifacts.
A completed task is never a sending approval.
'''+('''For the initial shortnote uplift or a standalone shortnote, read
inputs.previous_result and the exact release-referenced draft PDF/source if supplied. Make
the one required Oracle GPT Pro prior-work check of research/workflow.json (the owner
2026-11-04) and record its 'Prior-work check' section; make no other Oracle call. Perform
the sibling analysis of research/workflow.json yourself (which other conjectures, comments or open questions in the posing source and
its cross-referenced entries the argument settles or nearly settles; the strongest
corollary or generalization; whether the posing locator is exact; whether the Lean
coverage is stated precisely).
Coverage labels: use "Refuted" or "Proved" only for statements the source actually
asserts or conjectures, quoted at its locator. A converse, a universal reading or a
generalization the source did not assert is labelled "not asserted in the source;
fails for <example>" or "not posed; proved/obstruction proved", never "Refuted".
A question or problem the source poses (not an assertion) is labelled "Answered: yes" or
"Answered: no", never "Proved" or "Refuted".
Search for proofs of the posed statement and its siblings that appeared after the posing date (arXiv, Zenodo, figshare, OEIS edit history and linked papers, MathOverflow answers, the posing authors' pages and citing papers); credit the earliest proof found by date and later independent proofs in order; never claim priority; record the search scope and dates in the evidence.
Add every
few-line sibling result as a proved corollary. Explain relevant source-item coverage
(proved, refuted-and-corrected, prior proof cited, or not covered) in prose or a coverage table
as useful, and retain the complete mapping in private evidence; add a sibling's problem ID
to metadata only when an upstream trureturing record with that ID exists, never invent one. Name the resolved problem and its posers in the title, with no page, revision, identifier or date locator there (research/workflow.json); put the exact posing locator in the first abstract sentence. Link every
pinned .lean file in the PDF and state each declaration's scope, distinguishing
written proofs and finite checks. Finish with and report a self-audit checklist for
those requirements and for absence of process wording in public files, and return it
in self_audit.
''' if row['kind']=='shortnote' and row['request']['inputs'].get('note_round')!='draft'
       and not note_revisions.Revisions.is_merge(row)
       and row['request']['inputs'].get('automation_parent', {}).get('purpose') not in
       {'shortnote-value-uplift', 'shortnote-closure'}
       and not row['request']['inputs'].get('previous_result', {}).get('value_assessment') else '')+('''For
a completed shortnote final round, including a roundless task, return both fields
defined by short_note.closure in managed/research/workflow.json. Return every exact
uncovered statement in formalization_gaps or an explicit empty list. Give a concrete
editorial decision in value_assessment. Reuse prior-work evidence in closure and value
uplift continuations, including later revisions of those continuations. For a value
uplift read the previous assessment and try to prove a stronger statement, general
case, sharp bound or structural explanation. If that cannot be done, preserve the
note's exact deliverables and return outcome=completed with verdict=trivial and
explain the obstruction. Never file GitHub issues from an Agent.
Include the top-level prior_work_check described in research/workflow.json when
available. Use the exact posed statement and verified upstream resolution date.
Include public citations with a URL, release date and locator. Keep private
reports out of prior_work_check.
''' if row['kind']=='shortnote' and row['request']['inputs'].get('note_round')!='draft' else '')+('''If
this result uses any Outreach short note in the letter or handoff, identify its
exact reviewed version in top-level note_sources as a list of {task_id, result_hash}
using only eligible entries from the supplied note_bindings field, which includes
this task's own pinned bindings. Use only a completed note with an exact independent
PASS and eligible final round. Entries with a failure reason cannot be used. If a
note the letter or handoff needs is absent from note_bindings, do not read any control
snapshot or ledger asset; hold with a report that names the missing note. If
note_bindings has scope unavailable, hold with a report that says the binding data
was unavailable. If the source cannot be verified, hold.
''' if row['kind'] in {'firstcontact', 'reply', 'mathesis'} else '')+('''Execute exactly inputs.submission_round (missing = improve) from
managed/submission/workflow.json, applying rounds_policy, quality_bar and the stages;
stop at that round's deliverable. The evidence artifact must contain the per-round
new-content ledger and Oracle identifiers. A failed contribution gate returns outcome
hold with the redirect and board proposal.
the owner 2026-11-02 supersedes the workflow's operator checkpoints: Codex + Oracle
advance completed rounds autonomously; operator review waits until the owner prepares
to submit. For consult/uplift, choose the direction and fallback from the previous
result and Oracle evidence when review_feedback is null. Return hold or
needs-decision for a real stop or user choice; never invent an operator approval.
''' if row['kind']=='submission' else '')+(author_instructions+'\n' if row['kind']=='shortnote' else '')+('''For a reply or first contact with an outgoing letter, read managed/replies/voice.md
at the pinned revision. Apply the workflow's final voice_pass and include its
required 'voice pass' entry in self_audit for the exact body.
''' if row['kind'] in {'reply', 'firstcontact'} else '')+('''For a reply, read the complete thread and apply reply_pre_return_checks in
the pinned workflow. Read inputs/data mailbox_history across all threads with this correspondent.
Use the newest latest_sent entry across the correspondent's verified addresses
for its salutation and closing. Cite its internetMessageId. Hold if Sent evidence
exists for the correspondent and that entry is missing. Use drafts to check
saved-draft supersession. Hold if drafts_complete is false or missing. When it is
true, an absent historical ID or an empty list establishes absence from current
Drafts. When a current owner draft exists, route owner and consolidate its
substance, naming it in owner_brief.cautions_zh. Attachments built in this reply
task are reviewed with the exact packet. They need no separate short-note PASS
or note_sources entry. Bind an exact PASS for any existing Outreach short note
the reply attaches or cites.
When routing.mail is owner, or routing.questions is non-empty, include the required
top-level owner_brief object: summary_zh is one Chinese sentence describing what
the letter/result does, decisions_zh lists only concrete decisions the owner must make,
and cautions_zh lists checks before sending. Legacy results may omit owner_brief
when neither condition applies. Use self_audit for the salutation/latest-Sent,
saved-draft supersession, registry_patch, and attachment/claim checks.
''' if row['kind']=='reply' else '')+('''The source is our own Sent letter. Bind the reply packet to its Message-ID
using latest_inbound_message_id. Omit registry_patch because the source contains
no incoming message to register.
''' if effective_inputs(context).get('reply_source_direction') == 'outgoing' else '')+('''For every reply task, always return a top-level registry_patch describing the
latest incoming message, even when no praise, refusal, or new contact applies. The
patch is {incoming_summary: one factual English sentence, praise: [{quote: an exact
verbatim substring, context, story}], refusal: null or {quote: an exact verbatim
substring, scope}, new_contact: null or {name, title: Professor|Dr.|none,
title_evidence_url: HTTP(S), affiliation, evidence_url: HTTP(S)}, alias_of: null or {contact_id, evidence_ref, reason}}.
alias_of is optional for backward compatibility. Use alias_of, not new_contact,
when the sender is evidently an already-registered person writing from another
address: cite their existing contact_id from tables/contacts.json, the incoming
Message-ID or graph: reference in evidence_ref, and one factual English sentence
of at most 300 characters in reason explaining the identity evidence (for example,
the same display name and institutional domain continuing the same thread).
alias_of and new_contact must not both be non-null. Never guess: when identity is
uncertain leave both null and explain the uncertainty in self_audit. A refusal is only
an explicit decline of contact/collaboration or a request to stop; “busy, keep us
updated” is not a refusal. Set new_contact only when the sender is absent from
tables/contacts.json. Quotes must be copied verbatim from the latest incoming
message so the local operator can verify them offline. Research tasks with a
mailbox observation follow the same registry_patch contract.
''' if ((row['kind']=='reply' and effective_inputs(context).get('reply_source_direction') != 'outgoing')
       or (row['kind']=='research' and effective_inputs(context).get('mailbox_observation'))) else '')+(
        '\n'+capacity_line+'\n' if capacity_line else '')+'''TASK:
'''+connection+canonical(row['request'])+(
        note_revisions.sibling_inventory_prompt(row['data']['sibling_inventory'],
                                               context.get('data', {}).get('sibling_inventory', {}).get('scope'))
        if row['kind']=='shortnote' and 'sibling_inventory' in row.get('data',{}) else '')+(
        '\nCOORDINATOR-RESOLVED note_bindings (read-only ledger snapshot; request remains immutable):\n'
        +canonical(row['data']['note_bindings']) if row['kind'] in {'reply','firstcontact','mathesis'} and 'note_bindings' in row.get('data',{}) else '')+(
        '\nCOORDINATOR-RESOLVED THREAD INPUTS (verified Graph read; request remains immutable):\n'
        +canonical(row['data']['thread_inputs']) if row.get('data',{}).get('thread_inputs') else '')+(
        ('''\nCOORDINATOR MAILBOX HISTORY (fresh Graph snapshot; request remains immutable):
This complete coordinator snapshot IS the fresh recipient-specific mailbox evidence
required by the firstcontact workflow, even when table policy_fresh=false. CMA has
no mailbox access and must use this evidence. It covers verified aliases, Inbox,
Sent Items, Drafts and the delivery queue's attempts. Do not demand another mailbox
read. Use the effective To/Cc below for ONE letter to the remaining clear authors.
Report every excluded author. If current evidence shows that an effective recipient's
address is stale or unreachable, or the coordinator's feedback narrows the
recipients, omit that address from the packet and list it in result
recipient_exclusions as {"email","reason"}; never add a recipient. To is then the
first remaining planned To (else the first remaining author) and Cc the rest in order.
Prior correspondence/active threads must continue as
replies on the listed conversation IDs, never as cold contact. Preserve owner drafts
and reconcile uncertain sends. If nobody remains eligible, return outcome=hold,
packet=null, routing={mail:none,questions:[],independent_submission:null}, and name
the reply thread(s) or draft/attempt release condition in report. A metadata preview
does not suffice to compose a reply: a separately staged reply resolves the complete
thread through the coordinator. No firstcontact packet may target an excluded author.
'''+canonical(row['data']['mailbox_history'])+'\nEFFECTIVE FIRSTCONTACT RECIPIENTS:\n'+canonical({
            k:effective_inputs(context)[k] for k in ('recipient_emails','to','cc','excluded_recipients')})
        if row['kind']=='firstcontact' and row.get('data',{}).get('mailbox_history') else
        '''\nCOORDINATOR MAILBOX HISTORY ACROSS CORRESPONDENT THREADS (fresh Graph snapshot; request remains immutable):
This coordinator snapshot covers the correspondent's verified addresses across
Inbox, Sent Items and Drafts. CMA has no mailbox access and must use this
evidence. latest_sent is keyed by address, and drafts lists current unsent
matches across all covered addresses when drafts_complete is true. Use the
dedicated fields even when the corresponding message is outside the bounded
messages list. Reply sign-offs end with the names only (the owner 2026-11-04).
'''+canonical(row['data']['mailbox_history'])
        if row['kind']=='reply' and row.get('data',{}).get('mailbox_history') else ''))


def reply_signoff_gate(body):
    """Replies sign with the names only; affiliations belong to first contacts (the owner 2026-11-04, 11-09)."""
    lines=[line.strip() for line in str(body).strip().splitlines() if line.strip()]
    closing=next((i for i in range(len(lines)-1,-1,-1)
                  if re.match(r'(best|kind|warm)( regards| wishes)?,?$|regards,?$|sincerely,?$|cheers,?$',lines[i],re.I)),None)
    tail=lines[closing+1:] if closing is not None else lines[-3:]
    require(not any(marker in line.casefold() for line in tail for marker in settings('identity')['reply_affiliation_markers']),
            'Reply sign-off must end with the names only; remove the affiliation line')


def recipient_exclusions(result,intended):
    """Reviewed narrowing of a grouped first contact: only removals, each with a reason."""
    entries=result.get('recipient_exclusions') or []
    require(isinstance(entries,list),'recipient_exclusions must be a list')
    dropped=set()
    for entry in entries:
        require(isinstance(entry,dict) and set(entry)=={'email','reason'} and
                all(isinstance(entry[k],str) and entry[k].strip() for k in entry),
                'Invalid recipient_exclusions entry')
        address=email(entry['email'])
        require(address in intended and address not in dropped,
                'recipient_exclusions may only remove distinct preflighted recipients')
        dropped.add(address)
    require(not dropped or intended-dropped,'recipient_exclusions cannot remove every recipient')
    return dropped


def packet_artifact(result):
    packet=result.get('packet')
    if not isinstance(packet,dict) or 'artifact' not in packet:return None
    require(set(packet)=={'artifact'} and isinstance(packet['artifact'],str),
            'Invalid mail packet artifact reference')
    matches=[a for a in result['artifacts'] if a['name']==packet['artifact']]
    require(len(matches)==1 and matches[0]['role']=='mail-packet',
            'Packet must name one mail-packet artifact of this result')
    require(matches[0]['bytes']<=MAIL_PACKET_MAX_BYTES,'Mail packet artifact exceeds 25 MiB')
    return matches[0]


def older_firstcontact(row):
    pin = row['request'].get('workflow_hash')
    return isinstance(pin, str) and pin != workflow('firstcontact')


def _original_context(row):
    """The immutable prompt carries the exact identity and URL given at admission."""
    prompt = row.get('data', {}).get('prompt')
    if not isinstance(prompt, str):
        return {}
    _, _, line = prompt.partition('PRIVATE DATA LOCATIONS AND IDENTITY:\n')
    if not line:
        return {}
    try:
        context = json.loads(line.partition('\n')[0])
    except ValueError:
        return {}
    return context if isinstance(context, dict) else {}


@lru_cache(maxsize=32)
def _firstcontact_policy_at_pin(root, revision, split):
    """Read only an existing local policy blob. Shallow snapshots may lack it."""
    if not (root / '.git').exists() or not re.fullmatch('[0-9a-f]{40}', revision):
        return {}
    path = ('policy/' if split else '') + 'managed/firstcontact/workflow.json'
    try:
        result = recording.run(['git', '--no-lazy-fetch', 'cat-file', 'blob', f'{revision}:{path}'],
                               cwd=root, capture_output=True)
        policy = json.loads(result.stdout) if result.returncode == 0 else {}
    except (OSError, ValueError):
        return {}
    return policy if isinstance(policy, dict) else {}


def _firstcontact_closing(policy, identity, mathesis_url):
    compose = next((step['instructions'] for step in policy.get('steps', []) if step['id'] == 'compose'), [])
    ending = next((rule for rule in compose if rule.startswith('Ending:')), '')
    paragraphs = re.search(r'Closing paragraph 1: (.+) Closing paragraph 2: (.+) No work-plan paragraph', ending)
    if not paragraphs or not policy.get('closing_suffix_exact') or not policy.get('signature_exact'):
        return None
    signature = identity.get('firstcontact_signature')
    if ('[configured firstcontact_signature]' in policy['signature_exact'] and not signature or
            '[configured Mathesis URL]' in paragraphs[0] and not mathesis_url):
        return None
    return '\n\n'.join((policy['closing_suffix_exact'],
                        *(p.replace('[configured Mathesis URL]', mathesis_url or '') for p in paragraphs.groups()),
                        policy['signature_exact'].replace('[configured firstcontact_signature]', signature or '')))


def firstcontact_review_body_gate(body, packet=None, root=None, *, older=None):
    root = ROOT if root is None else root
    greeting, _, prose = body.strip().partition('\n')
    paragraphs = re.split(r'\n\s*\n', prose.lstrip(), maxsplit=4)
    opening = paragraphs[0].casefold()
    if older is None:
        require(re.search(r'(?<!\w)' + re.escape(FIRSTCONTACT_OPENING_PHRASE) + r'(?!\w)', opening),
                f"First-contact opening must keep '{FIRSTCONTACT_OPENING_PHRASE}'")
        identity = settings('identity')
        terms = identity['firstcontact_opening_terms']
    else:
        context = _original_context(older)
        identity = context.get('identity') or {}
        terms = identity.get('firstcontact_opening_terms', [])
    require(all(term in opening for term in (*terms, 'https://github.com/the-omega-institute/trureturing',
        'https://www.trureturing.org/', 'ai orchestration', 'connect', 'lean')),
        'First-contact opening is missing required content')
    if packet is not None:
        firstcontact_greeting_gate(greeting, [*packet['to'], *packet['cc']], root)
    if older is None:
        policy = json.loads(workflow_text('firstcontact/workflow.json', None))
        url = settings('mathesis')['base_url'].rstrip('/') + '/'
        closing = _firstcontact_closing(policy, identity, url)
        require(closing is not None, 'First-contact closing requirements are missing from the workflow')
    else:
        request = older['request']
        pin = request.get('policy_revision') or request.get('source_revision') or ''
        policy = _firstcontact_policy_at_pin(root, pin, bool(request.get('policy_revision')))
        closing = _firstcontact_closing(policy, identity, context.get('mathesis_url'))
        if closing is None:
            # A replay or shallow checkout can lack the old compose template.
            # Retain the invitation, two paragraphs and recorded signature.
            closing = identity.get('firstcontact_signature', '')
            require(len(paragraphs) >= 5, FIRSTCONTACT_CLOSING_ERROR)
    require(body.rstrip().endswith(closing), FIRSTCONTACT_CLOSING_ERROR)


def edited_review_result(row, body):
    """Build the exact replacement result and its immutable packet bytes."""
    original=row['data']['result']
    require(original.get('outcome')=='completed' and isinstance(original.get('packet'),dict)
            and 'body' in original['packet'],'edited_body requires a completed result with a mail packet')
    body=body.replace('\r\n','\n').replace('\r','\n')
    packet={**original['packet'],'body':body}
    raw=canonical(packet).encode('utf-8')
    require(len(raw)<=MAIL_PACKET_MAX_BYTES,'Edited mail packet exceeds 25 MiB')
    require(not re.search(r'—|(?<!\S)–|–(?!\S)',body),
            'Edited body must not use em or en dashes as sentence punctuation')
    sha=hashlib.sha256(raw).hexdigest()
    artifact={'release_tag':'outreach-task-'+row['id'],'name':'reviewed-packet-'+sha+'.json',
              'role':'mail-packet','bytes':len(raw),'sha256':sha}
    artifacts=[a for a in original['artifacts'] if a['role']!='mail-packet']+[artifact]
    result={**original,'packet':packet,'artifacts':artifacts}
    validate_result(result,row,allow_packet_artifact=False,review_edit=True)
    return result,artifact,raw


def validate_result(result,row,*,allow_packet_artifact=True,review_edit=False):
    fields={'schema_version','task_id','outcome','report','artifacts','packet'}
    registry_allowed = (row['kind'] == 'reply' and
                        effective_inputs(row).get('reply_source_direction') != 'outgoing') or (
        row['kind'] == 'research' and bool(effective_inputs(row).get('mailbox_observation')))
    optional={'routing', 'self_audit', 'headline'} | ({'author_contacts','author_contacts_reason'} if row['kind'] in {'shortnote','research'} else set())
    triage = row['kind'] == 'research' and row.get('request', {}).get('inputs', {}).get('kind_tag') == 'triage'
    if triage:
        optional.add('triage_actions')
    if row['kind'] == 'shortnote':
        optional |= {'formalization_gaps', 'value_assessment', 'prior_work_check'}
    if row['kind'] in {'firstcontact', 'reply', 'mathesis'}:
        optional.add('note_sources')
    if row['kind'] in {'reply','firstcontact','research'}:
        optional.add('owner_brief')
    if row['kind'] == 'firstcontact':
        optional.add('recipient_exclusions')
    if registry_allowed: optional.add('registry_patch')
    require(isinstance(result,dict),'Invalid CMA result contract: expected a JSON object')
    unexpected=sorted(set(result)-fields-optional)
    missing=sorted(fields-set(result))
    require(not unexpected and not missing,
            'Invalid CMA result contract: unexpected keys '+repr(unexpected)+' / missing keys '+repr(missing))
    require(result['schema_version']==1 and result['task_id']==row['id'],'Wrong CMA result identity')
    require(result['outcome'] in {'completed','hold','no-reply','needs-decision'} and isinstance(result['report'],str) and result['report'].strip(),'Missing research judgment')
    if 'note_sources' in result:
        note_closure.validate_sources(result['note_sources'])
    if row['kind'] == 'shortnote':
        from .prior_work_evidence import validate as validate_prior_work
        request = row.get('request', {})
        final = result['outcome'] == 'completed' and request.get('inputs', {}).get('note_round') != 'draft'
        note_closure.validate_result(result, required=final and request.get('workflow_hash') == workflow('shortnote'))
        if 'prior_work_check' in result:
            validate_prior_work(result['prior_work_check'])
        require(not note_closure.trivial(result) or result['outcome'] == 'completed',
                'A trivial note must return its completed artifacts and value assessment for uplift')
    if 'headline' in result:
        headline = result['headline']
        require(isinstance(headline, str), 'headline must be a string')
        require(headline.strip() and len(headline) <= 300 and headline.splitlines() == [headline]
                and re.search(r'[A-Za-z]', headline),
                'headline must be one English line of 1..300 characters')
    if 'self_audit' in result:
        audit = result['self_audit']
        require(isinstance(audit, list), 'self_audit must be a list')
        for item in audit:
            require(isinstance(item, dict) and set(item) == {'check','status','note'} and
                    all(isinstance(item[k], str) and item[k].strip() for k in item) and
                    item['status'] in {'pass','fail','n/a'},
                    'Invalid self_audit entry')
    if 'registry_patch' in result:
        patch = result['registry_patch']
        require(isinstance(patch, dict) and
                {'incoming_summary','praise','refusal','new_contact'} <= set(patch) and
                set(patch) <= {'incoming_summary','praise','refusal','new_contact','alias_of','engagements'},
                'Invalid registry_patch shape')
        summary = patch['incoming_summary']
        require(isinstance(summary, str) and summary.strip() and '\n' not in summary and
                re.search(r'[A-Za-z]', summary) and len(summary) <= 400,
                'incoming_summary must be one short factual English line')
        praise = patch['praise']
        require(isinstance(praise, list), 'registry_patch praise must be a list')
        for item in praise:
            require(isinstance(item, dict) and set(item) == {'quote','context','story'} and
                    all(isinstance(item[k], str) and item[k].strip() for k in item),
                    'Invalid registry_patch praise entry')
        refusal = patch['refusal']
        require(refusal is None or (isinstance(refusal, dict) and set(refusal) == {'quote','scope'} and
                                    all(isinstance(refusal[k], str) and refusal[k].strip() for k in refusal)),
                'Invalid registry_patch refusal')
        from .registry import _validate_alias, people, read as read_registry
        alias = _validate_alias(patch)
        if alias is not None:
            require(any(c['id'] == alias['contact_id'] for c in read_registry(ROOT, 'contacts')['contacts']),
                    'registry_patch alias_of contact_id does not exist')
            observation = effective_inputs(row).get('mailbox_observation', {})
            sender = observation.get('email') if isinstance(observation, dict) else None
            if sender:
                require(not any(sender.casefold() in p['emails'] for p in people(ROOT)),
                        'registry_patch alias_of is only for an unregistered sender')
        contact = patch['new_contact']
        if contact is not None:
            from .author_contacts import url
            require(isinstance(contact, dict) and set(contact) ==
                    {'name','title','title_evidence_url','affiliation','evidence_url'} and
                    all(isinstance(contact[k], str) and contact[k].strip() for k in
                        ('name','title_evidence_url','affiliation','evidence_url')) and
                    contact['title'] in {'Professor','Dr.','none'},
                    'Invalid registry_patch new_contact')
            url(contact['title_evidence_url']); url(contact['evidence_url'])
            observation = effective_inputs(row).get('mailbox_observation', {})
            sender = observation.get('email') if isinstance(observation, dict) else None
            if sender:
                from .registry import people
                require(not any(sender.casefold() in p['emails'] for p in people(ROOT)),
                        'registry_patch new_contact is only for an unregistered sender')
        if 'engagements' in patch:
            from .engagements import native as engagement_native
            engagement_native('patch', tables={}, patch=patch['engagements'], now=0)
    from .automation import validate_routing
    validate_routing(result,row)
    if triage:
        from .reply_holding import validate_actions
        validate_actions(result, row)
    if 'owner_brief' in result:
        require(row['kind'] in {'reply','firstcontact','research'},
                'owner_brief is only valid for correspondence or research results')
        brief = result['owner_brief']
        require(isinstance(brief, dict) and set(brief) == {'summary_zh','decisions_zh','cautions_zh'},
                'Invalid owner_brief shape')
        require(isinstance(brief['summary_zh'], str) and brief['summary_zh'].strip() and
                '\n' not in brief['summary_zh'] and re.search(r'[\u3400-\u9fff]', brief['summary_zh']),
                'owner_brief.summary_zh must be one Chinese sentence')
        require(sum(brief['summary_zh'].count(mark) for mark in '。！？') <= 1,
                'owner_brief.summary_zh must be one Chinese sentence')
        for key in ('decisions_zh','cautions_zh'):
            values = brief[key]
            require(isinstance(values, list), 'owner_brief.' + key + ' must be a list')
            for value in values:
                require(isinstance(value, str) and value.strip() and '\n' not in value and
                        re.search(r'[\u3400-\u9fff]', value),
                        'owner_brief.' + key + ' entries must be Chinese strings')
    route = result.get('routing') or {}
    if route.get('mail') == 'owner' or route.get('questions'):
        require('owner_brief' in result, 'Owner routing or user questions require owner_brief')
    # Strict when present. Notes admitted before the author-contact contract may omit it;
    # the reviewer bounces new notes without it and work() lists PASS notes still lacking it.
    if 'author_contacts' in result or 'author_contacts_reason' in result:
        from .author_contacts import validate as validate_authors
        validate_authors(result, row.get('request'))
    if result['outcome']=='no-reply':
        require(row['kind']=='reply' and result.get('routing',{}).get('mail')=='none'
                and result['packet'] is None,'No-reply must be an explicit correspondence judgment')
    if result['outcome']=='needs-decision':
        require(result.get('routing',{}).get('questions') and result['packet'] is None,
                'A decision request must expose its questions for independent review')
    require(isinstance(result['artifacts'],list),'Missing artifact list')
    require(len(result['artifacts'])<=100,'Too many task artifacts')
    names=[]
    for a in result['artifacts']:
        fields={'release_tag','name','sha256','bytes','role'}
        require(set(a) in (fields,fields|{'agent_path'}),'Invalid artifact reference')
        require(all(isinstance(a[k],str) and a[k].strip() for k in ['release_tag','name','role']),'Invalid artifact identity')
        require(a['release_tag']=='outreach-task-'+row['id'],'Artifacts must belong to this task release')
        require(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,199}',a['name']) is not None,'Invalid artifact filename')
        require(isinstance(a['sha256'],str) and len(a['sha256'])==64 and all(c in '0123456789abcdef' for c in a['sha256']),'Invalid artifact checksum')
        require(type(a['bytes']) is int and a['bytes']>0,'Invalid artifact size')
        names.append(a['name'])
        if 'agent_path' in a:
            require(isinstance(a['agent_path'],str) and re.fullmatch(r'deliverables/[A-Za-z0-9][A-Za-z0-9._/-]{0,499}',a['agent_path'])
                    and all(p not in {'','.', '..'} for p in a['agent_path'].split('/'))
                    and a['bytes']<=30*1024*1024,'Invalid Agent artifact path or size')
    require(len(names)==len(set(names)),'Duplicate task artifact name')
    reference=packet_artifact(result)
    if reference is not None:
        require(allow_packet_artifact and row['kind'] in {'reply','firstcontact'}
                and result['outcome']=='completed','Mail packet artifact is not allowed here')
    if row['kind']=='shortnote' and result['outcome']=='completed':
        require({'note-tex','note-pdf'}<=set(a['role'] for a in result['artifacts']),'Short note needs source and PDF')
    if row['kind']=='submission' and result['outcome']=='completed':
        require({'manuscript-pdf','manuscript-tex','source-archive','evidence'} <=
                {a['role'] for a in result['artifacts']},'Submission preparation needs source, PDF, archive and reviews')
    if (row['kind'] in {'firstcontact','reply','daily'} and result['outcome']=='completed'
            and result.get('routing',{}).get('mail')!='none'):
        from .firstcontact_history import paper_contact_hold, PAPER_CONTACT_REASON
        require(paper_contact_hold(row, ROOT) is None, PAPER_CONTACT_REASON)
        from .queue import validate_packet
        if reference is not None:return  # Validate the exact packet after verified readback.
        require(isinstance(result['packet'],dict) and result['packet'].get('kind')==row['kind'],'Missing exact outgoing packet')
        validate_packet(result['packet'])
        if row['kind']=='reply':
            plan = row['request']['inputs'].get('converted_firstcontact')
            if plan is not None:
                from .paper_held import packet_recipients
                packet_recipients(plan, result['packet'])
            reply_signoff_gate(result['packet'].get('body',''))
            inputs=effective_inputs(row)
            for key in ['thread_id','latest_inbound_message_id']:
                if key in inputs:require(result['packet'][key]==inputs[key],'Reply packet changed its source '+key)
            # Preserve historical provenance; approved_route decides this letter's ownership.
            require(not inputs.get('user_decision_ever') or result['packet']['user_decision_ever'],
                    'A revision cannot clear user-decision history')
        if row['kind']=='firstcontact':
            packet = result['packet']
            if not review_edit and older_firstcontact(row):
                # Collect under either complete contract. Keep the pinned
                # repair reason if neither accepts the draft.
                try:
                    firstcontact_review_body_gate(packet['body'], packet, older=row)
                except GateError as pinned:
                    try:
                        firstcontact_review_body_gate(packet['body'], packet)
                    except GateError:
                        raise pinned from None
            else:
                firstcontact_review_body_gate(packet['body'], packet)
            history=row.get('data',{}).get('mailbox_history')
            if history is not None:
                require(history.get('complete') is True, 'Fresh first-contact mailbox history is incomplete')
            firstcontact_gate({**row['request'], 'inputs':effective_inputs(row)},ROOT)
            actual=set(result['packet']['to']+result['packet']['cc'])
            inputs=effective_inputs(row)
            intended={email(a) for a in inputs['recipient_emails']}
            dropped=recipient_exclusions(result,intended)
            require(actual==intended-dropped,'First-contact packet To/Cc differ from the preflighted recipients; stage a revised request')
            if 'to' in inputs and not dropped:
                require(result['packet']['to']==inputs['to'] and result['packet']['cc']==inputs['cc'],
                        'First-contact packet changed the grouped To/Cc order')
            elif dropped:
                order=[a for a in inputs['recipient_emails'] if email(a) not in dropped]
                preferred=[a for a in inputs.get('to',[]) if email(a) not in dropped]
                to=preferred[:1] or order[:1]
                require([email(a) for a in result['packet']['to']]==[email(a) for a in to] and
                        [email(a) for a in result['packet']['cc']]==[email(a) for a in order if a not in to],
                        'First-contact packet changed the grouped To/Cc order')


ARTIFACT_WORKERS=4
ARTIFACT_READ_DELAYS=(3,10)
ARTIFACT_SAVE_INTERVAL=30


def read_agent_artifact(cma,agent_id,a,lock,can_read):
    """One CMA file read at a time: concurrent reads of an Agent's files are
    refused with file_capacity (HTTP 409/429), which stalled every collection
    for hours on 2026-11-08. Brief refusals are retried."""
    for delay in ARTIFACT_READ_DELAYS+(None,):
        try:
            with lock:
                if not can_read():return None
                return cma.artifact(agent_id,a['agent_path'],a['bytes'],a['sha256'])
        except Exception as exc:
            if 'file_runtime_not_ready' in str(exc):
                # CMA reclaims the file runtime of an Agent idle for hours after
                # its turn completed (11 rows on 2026-11-08). One repair turn on
                # the original Agent restarts it; the files stay in its worktree.
                raise ValueError('Artifact '+a['agent_path']+' could not be read: the Agent file runtime '
                                 'was not ready (file_runtime_not_ready). Confirm every listed deliverable '
                                 'still exists unchanged in your worktree and return the same final JSON.') from exc
            if delay is None or 'file_capacity' not in str(exc):raise
            if not can_read(delay):return None
            time.sleep(delay)


def artifact_key(releases,a):
    return digest([getattr(releases,'repo',None),a['release_tag'],a['name'],a['bytes'],a['sha256']])


def presentation_native(result, **args):
    from .note_chain import call_native
    response = call_native({'schema': 'outreach.shortnote-presentation.v1',
                            'result': {k: result[k] for k in ('outcome', 'report', 'artifacts')}, **args},
                           program='outreach-creation-recovery', label='Short-note presentation',
                           input_bound=224 * 1024 * 1024)
    if 'workflow' in args and isinstance(response, dict) and set(response) == {'policy_error'}:
        raise RuntimeError(response['policy_error'])
    return response


def shortnote_workflow(request):
    """Use this request's pinned research policy, including the data overlay."""
    path = 'research/workflow.json'
    try:
        raw = workflow_text(path, request['source_revision'], request.get('policy_revision'))
    except (FileNotFoundError, ValueError):
        # A shallow checkout can still prove the exact workflow by digest.
        try:
            files = workflow_inputs('shortnote')
            if digest(files) != request['workflow_hash']:
                raise RuntimeError('Pinned short-note workflow unavailable')
            raw = files[path]
        except (OSError, ValueError, KeyError, TypeError):
            raise RuntimeError('Pinned short-note workflow unavailable') from None
    try:
        return json.loads(raw)
    except json.JSONDecodeError as error:
        # A policy read failure is not an agent-correctable package defect.
        raise RuntimeError('Invalid pinned short-note workflow') from error


def collected_state(data, presentation, tasks, row):
    result = data['result']
    if not presentation:
        return 'held' if result['outcome'] == 'hold' else 'awaiting-review'
    from .source_notes import INVENTORY_ERRORS, shortnote_request_row
    check_ownership = 'metadata.json' in presentation
    try:
        siblings = [{'id': task_id, 'kind': 'shortnote', 'state': state,
                     'request': {'inputs': {'pipeline': {'result_id': result_id}}},
                     'data': {'result': {'outcome': outcome, 'headline': headline}}}
                    for task_id, state, result_id, outcome, headline in tasks.db.execute("""
                        SELECT id, state, json_extract(request, '$.inputs.pipeline.result_id'),
                               json_extract(data, '$.result.outcome'),
                               CASE WHEN json_type(data, '$.result.headline') = 'text'
                                    THEN json_extract(data, '$.result.headline') END
                        FROM tasks WHERE kind='shortnote' AND state!='superseded' AND id!=?
                    """, (row['id'],))] if check_ownership else []
    except INVENTORY_ERRORS as error:
        siblings = []
        result['report'] += f'\n\nShort-note sibling ownership check unavailable ({type(error).__name__}).'
    decision = presentation_native(result, files=presentation, task=shortnote_request_row(row), tasks=siblings)
    require(decision['state'] in {'awaiting-review', 'bounced'} and isinstance(decision['report'], str)
            and (decision['review'] is None if decision['state'] == 'awaiting-review' else
                 decision['review']['verdict'] == 'BOUNCE'), 'Invalid presentation decision')
    result['report'] = decision['report']
    if decision['review'] is not None:
        data['review'] = decision['review']
    if decision['problem_ids'] is not None:
        data['shortnote_problem_ids'] = decision['problem_ids']
    return decision['state']


def read_release_artifact(releases, artifact, directory):
    releases.run('release', 'download', artifact['release_tag'], '--repo', releases.repo,
                 '--pattern', artifact['name'], '--dir', str(directory))
    raw = (Path(directory) / artifact['name']).read_bytes()
    require(len(raw) == artifact['bytes'] and hashlib.sha256(raw).hexdigest() == artifact['sha256'],
            'Artifact readback failed')
    return raw


def verify_artifacts(result,releases,folder,cma=None,agent_id=None,*,progress=None,checkpoint=None,
                     tick=None,unit_deadline=None,shortnote=False,presentation=None,request=None):
    from concurrent.futures import ThreadPoolExecutor, FIRST_COMPLETED, wait
    reference=packet_artifact(result)
    import threading
    from queue import SimpleQueue
    lock=threading.Lock()
    progress={} if progress is None else progress
    observations=SimpleQueue()
    deferred=object()
    stage_deadline=tick.limit() if tick else float('inf')
    capped=tick is not None and unit_deadline is not None
    start_deadline=min(stage_deadline,unit_deadline) if capped else stage_deadline
    def within_unit():
        return not capped or tick.clock()<unit_deadline
    def can_start(delay=0):
        return not tick or tick.clock()+delay<start_deadline

    from .publication import uses_legacy_metadata, reviewed_json, reviewed_metadata
    check_metadata=shortnote and result['outcome']=='completed' and uses_legacy_metadata(result)
    selected, repair_inputs, staged = {}, set(), {}
    if shortnote and result['outcome']=='completed':
        if request is not None and request['inputs'].get('note_round') != 'draft':
            policy = shortnote_workflow(request)
            plan = presentation_native(result, workflow=policy)
            # The older helper returned just the files. A GateError or a
            # missing key here would charge the Agent a repair attempt.
            if (not isinstance(plan, dict) or set(plan) != {'files', 'provenance'}
                    or not isinstance(plan['files'], dict) or not isinstance(plan['provenance'], list)
                    or not all(isinstance(n, str) and n in plan['files'] for n in plan['provenance'])):
                raise RuntimeError('Invalid short-note repair plan. Rebuild outreach-creation-recovery.')
            repair_inputs = set(plan['provenance'])
            selected = plan['files'] if presentation is not None else dict.fromkeys(repair_inputs)
        elif presentation is not None:
            selected = presentation_native(result)

    def check_note():
        from .publication import InvalidPackage
        files = {name: selected[name] for name in repair_inputs}
        decision = presentation_native(result, workflow=policy, files=files)
        if (not isinstance(decision, dict) or set(decision) != {'repair'}
                or decision['repair'] is not None and not isinstance(decision['repair'], str)):
            raise RuntimeError('Invalid short-note repair response. Rebuild outreach-creation-recovery.')
        error = decision['repair']
        if error is not None:
            raise InvalidPackage(error)

    def validate_metadata(a,raw):
        if check_metadata and a['name']=='metadata.json':
            reviewed_metadata(reviewed_json(raw))

    def flush():
        # Worker threads only report observations. SQLite and snapshot writes
        # belong to the coordinator thread, including when another file failed.
        changed=False
        while not observations.empty():
            key,status=observations.get()
            progress[key]=status;changed=True
        if checkpoint and (changed or tick):checkpoint()
    def preserve(a, *, preview=False):
        if not capped:return collect(a, preview)
        try:
            with artifact_io_budget(tick.clock,unit_deadline):
                return collect(a, preview)
        except (TimeoutError, subprocess.TimeoutExpired, URLError):
            if within_unit():raise
            return deferred

    def needs_upload(a, key):
        return 'agent_path' in a and progress.get(key) not in {'preserved','verified'}

    def collect(a, preview):
        if not can_start():return deferred
        key=artifact_key(releases,a)
        with tempfile.TemporaryDirectory(prefix='artifact-',dir=folder) as temp:
            dest=Path(temp);path=dest/a['name']
            if needs_upload(a, key):
                require(cma is not None and bool(agent_id),'Agent file delivery needs its original Agent')
                raw=staged.get(a['name'])
                if raw is None:
                    raw=read_agent_artifact(cma,agent_id,a,lock,can_start)
                if raw is None or not within_unit():return deferred
                # Invalid bytes must never occupy an immutable Release name.
                validate_metadata(a,raw)
                if preview:
                    staged[a['name']]=raw
                    return raw.decode('utf-8', errors='replace')
                path.write_bytes(raw)
                releases.preserve_task(path,a['release_tag'])
                observations.put((key,'preserved'))
                path.unlink()
            if not within_unit():return deferred
            raw=read_release_artifact(releases,a,dest)
            observations.put((key,'verified'))
            validate_metadata(a,raw)
            if a['name'] in selected:
                return raw.decode('utf-8', errors='replace')
            if a is reference:
                # Parse only the preserved, checksum-verified Release readback.
                return json.loads(path.read_text(encoding='utf-8'))
        return None
    artifacts=result['artifacts']
    # A bad manuscript must leave even the PDF name free for correction.
    # Keep new source bytes in memory until the check passes. Existing files
    # come from the same verified Release readback as a resumed collection.
    preview = repair_inputs if repair_inputs and any(needs_upload(a, artifact_key(releases,a))
                                                      for a in artifacts) else set()
    if preview:
        for a in artifacts:
            name=a['name']
            if name not in preview:continue
            try:
                value=preserve(a, preview=True)
            finally:
                flush()
            if value is deferred:return False
            selected[name]=value
        check_note()
    remaining=[a for a in artifacts if (a['name'] not in preview or a['name'] in staged) and
               (a is reference or a['name'] in selected or (check_metadata and a['name']=='metadata.json')
                or progress.get(artifact_key(releases,a))!='verified')]
    if tick and reference is not None:
        # Read the packet on the final pass so its parsed contents stay local.
        remaining=[a for a in remaining if a is not reference]+[reference]
    packet=None
    offset=0
    batch_size=ARTIFACT_WORKERS if tick else len(remaining)
    # The first upload creates the task Release. Later uploads/readbacks can
    # overlap, while a worker waiting for CMA gets a fresh budget check.
    with ThreadPoolExecutor(max_workers=ARTIFACT_WORKERS) as pool:
        while offset<len(remaining):
            if not can_start():return False
            width=1 if offset==0 else batch_size
            if tick and reference is not None and offset<len(remaining)-1:
                width=min(width,len(remaining)-offset-1)
            batch=remaining[offset:offset+width]
            futures=[pool.submit(preserve,a) for a in batch]
            pending=set(futures)
            while pending:
                _,pending=wait(pending,timeout=1 if tick else None,return_when=FIRST_COMPLETED)
                flush()
            deferred_batch=False
            for a,future in zip(batch,futures):
                value=future.result()
                deferred_batch |= value is deferred
                if a['name'] in selected:selected[a['name']]=value
                if a is reference:packet=value
            if deferred_batch:return False
            offset+=len(batch)
    if repair_inputs and (not preview or staged):
        check_note()  # Compare the exact bytes the reviewer will download.
    # Review binds portable Release identities; runtime paths are no longer needed.
    for a in artifacts:a.pop('agent_path',None)
    if reference is not None:
        result['packet']=packet
    if presentation is not None:
        presentation.update(selected)
    return True


CAPACITY_RETRIES=24
RUNTIME_RETRIES=3
TRANSPORT_RETRIES=2
RETIRE_HISTORY_PER_TICK=6
# A task cleanup refusal must remain visible without issuing an endless stream
# of stop/delete requests. CMA lifecycle calls retain their original keys, so
# three refusals are enough before handing the unresolved object to an
# operator. Accepted operations use a separate observation deadline.
RETIRE_TASK_RETRIES=3
CREDIT_RETRIES=50
CREDIT_PROBE_ACCEPT=15*60
RATE_LIMIT_RETRIES=5


def capacity_failure(op):
    return 'sandbox limit reached' in str(op.get('error') or '').lower()


def runtime_failure(op):
    # A pool Sandbox briefly leaves 'active' (e.g. credential_rotating on
    # 2026-11-08); creating an Agent there is refused and a fresh slot works.
    error=str(op.get('error') or '').lower()
    return 'runtime preparation failed' in error or 'sandbox is not active' in error


def requeue_large_task(ledger,value):
    event=digest(value)
    if ledger.tasks.db.execute('SELECT 1 FROM control_events WHERE id=?',(event,)).fetchone():return
    row=ledger.tasks.get(value['task_id'])
    require(row['request_hash']==value['request_hash'],'Requeue request hash changed')
    recovery=row['data'].get('recovery',{})
    error_class=recovery.get('error_class',row['data'].get('error_class'))
    # Oversized prompts restart with offloaded inputs; transient CMA failures
    # whose bounded retries on the same Agent are exhausted restart on a new one.
    # sandbox-failed: both automatic attempts landed in a failed Sandbox; the
    # operator requeues once that Sandbox has been retired from the pool.
    exhausted=error_class in {'rate-limit','network','sandbox-failed'} and recovery.get('status')=='needs-operator'
    # Provisioning refused before this was retryable leaves no Agent work.
    inactive=(not row['data'].get('response_id') and
              'sandbox is not active' in str(row['data'].get('operation_error') or '').lower())
    exhausted=exhausted or inactive
    require(row['state']=='failed' and (error_class=='request-too-large' or exhausted),
            'Only failed request-too-large or retry-exhausted transient tasks may be requeued')
    data=row['data']
    queued={'execution_history':[*data.get('execution_history',[]),data],
            'execution_restart':('operator-' if exhausted else 'prompt-offload-')+event[:16]}
    with ledger.tasks.tx():
        ledger.tasks._update(row['id'],row['revision'],'queued',queued)
        ledger.tasks.db.execute('INSERT INTO control_events VALUES(?,?)',(event,canonical(value)))


def adopt_pool_sandbox(ledger,value,secret):
    """Apply an operator-signed adoption of an existing CMA Sandbox into a pool group.

    Used when the account Sandbox quota is held by Sandboxes CMA cannot retire
    and a healthy Sandbox of ours exists outside the pool (owner decision
    2026-11-22: replies and first contacts keep separate Sandboxes). Pool
    health verifies the Sandbox on the next tick.
    A Sandbox on the cleanup list returns only from a rotation CMA retained or
    a revive stall CMA has since completed (sandbox_pool.readoption_refusal);
    it leaves that list in the same transaction and keeps its placement count.
    """
    require(bool(secret),'Recovery verification key is not configured')
    require(set(value)=={'schema_version','sandbox_id','workspace_id','group','reason','signature'}
            and value['schema_version']==1,'Invalid pool adoption request')
    signed={k:v for k,v in value.items() if k!='signature'}
    signature=hmac.new(secret.encode(),canonical(signed).encode(),hashlib.sha256).hexdigest()
    require(isinstance(value['signature'],str) and hmac.compare_digest(signature,value['signature']),
            'Pool adoption signature failed')
    require(all(isinstance(value[k],str) and value[k].strip() for k in ('sandbox_id','workspace_id','group','reason')),
            'Pool adoption needs sandbox, workspace, group and reason')
    require(value['sandbox_id'].startswith('sbx_') and value['workspace_id'].startswith('wks_'),'Invalid CMA identifiers')
    from .location import settings
    groups={g['name']:g for g in (settings('sandbox_pool') or {}).get('groups',[])}
    require(value['group'] in groups,'Unknown pool group '+value['group'])
    require('host' not in groups[value['group']], 'Cannot adopt a Sandbox into hosted group '+value['group'])
    event=digest(value)
    with ledger.tasks.tx():
        db=ledger.tasks.db
        if db.execute('SELECT 1 FROM control_events WHERE id=?',(event,)).fetchone():return
        row=db.execute("SELECT payload FROM pipeline_state WHERE key='sandbox_pool'").fetchone()
        entries=json.loads(row[0]) if row else []
        require(not any(e.get('sandbox_id')==value['sandbox_id'] for e in entries),'Sandbox is already in the pool')
        cleanup=db.execute("SELECT payload FROM pipeline_state WHERE key='sandbox_pool_cleanup'").fetchone()
        cleanup=json.loads(cleanup[0]) if cleanup else []
        prior=next((e for e in cleanup if e.get('sandbox_id')==value['sandbox_id']),None)
        entry={'sandbox_id':value['sandbox_id'],'workspace_id':value['workspace_id'],
               'created_by_task':'operator-adopt-'+event[:16],'state':'active',
               'idle_since':ledger.tasks.clock(),'agents_placed':0,'group':value['group']}
        if prior is not None:
            from .sandbox_pool import readoption_refusal
            refusal=readoption_refusal(prior,ledger.tasks.all())
            if refusal is None and prior.get('workspace_id') not in (None,value['workspace_id']):
                refusal='workspace differs'
            require(refusal is None,'Sandbox is on the cleanup list: '+str(refusal))
            cleanup.remove(prior)
            entry.update(agents_placed=prior.get('agents_placed',0),
                         readopted={'rotated':prior.get('rotated'),'cleanup_reason':(prior.get('cleanup') or {}).get('reason')})
            db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',('sandbox_pool_cleanup',canonical(cleanup)))
        entries.append(entry)
        db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',('sandbox_pool',canonical(entries)))
        db.execute('INSERT INTO control_events VALUES(?,?)',(event,canonical(value)))


def cleanup_check_binding(tasks, *, task_id=None, sandbox_id=None):
    """Bind an acknowledgement to the current check and its containing row.

    Pool entries have no numeric revision; their canonical digest is the row's
    content revision. Task rows use the ledger's monotonic revision number.
    """
    if task_id is not None:
        row=tasks.get(task_id)
        check=(row['data'].get('cleanup') or {}).get('operator_check')
        revision=row['revision']
    else:
        record=tasks.db.execute("SELECT payload FROM pipeline_state WHERE key='sandbox_pool_cleanup'").fetchone()
        entries=json.loads(record[0]) if record else []
        entry=next((e for e in entries if e.get('sandbox_id')==sandbox_id),None)
        require(entry is not None,'Sandbox cleanup row is missing')
        nested=(entry.get('cleanup') or {}).get('operator_check')
        check=entry.get('operator_check') or nested
        require(not nested or nested==check,'Sandbox cleanup checks disagree')
        record=tasks.db.execute("SELECT payload FROM pipeline_state WHERE key='sandbox_pool_operator_checks'").fetchone()
        checks=json.loads(record[0]) if record else []
        require(all(item.get('check')==check for item in checks if item.get('sandbox_id')==sandbox_id),
                'Sandbox cleanup checks disagree')
        revision=digest(entry)
    require(isinstance(check,dict) and bool(check),'Cleanup operator check is missing')
    return {'check_digest':digest(check),'row_revision':revision}


def clear_sandbox_operator_check(ledger,value,secret):
    """Apply a signed operator acknowledgement to one pool cleanup check."""
    require(bool(secret),'Recovery verification key is not configured')
    require(set(value)=={'schema_version','sandbox_id','reason','check_digest','row_revision','signature'} and
            value['schema_version']==1,'Invalid Sandbox cleanup acknowledgement')
    require(isinstance(value['sandbox_id'],str) and value['sandbox_id'].startswith('sbx_') and
            isinstance(value['reason'],str) and value['reason'].strip(),
            'Sandbox cleanup acknowledgement needs sandbox and reason')
    signed={k:v for k,v in value.items() if k!='signature'}
    signature=hmac.new(secret.encode(),canonical(signed).encode(),hashlib.sha256).hexdigest()
    require(isinstance(value['signature'],str) and hmac.compare_digest(signature,value['signature']),
            'Cleanup acknowledgement signature failed')
    event=digest(value)
    with ledger.tasks.tx():
        db=ledger.tasks.db
        if db.execute('SELECT 1 FROM control_events WHERE id=?',(event,)).fetchone():return
        binding=cleanup_check_binding(ledger.tasks,sandbox_id=value['sandbox_id'])
        require(value['check_digest']==binding['check_digest'],'Cleanup operator check changed')
        require(value['row_revision']==binding['row_revision'],'Sandbox cleanup row revision changed')
        record=db.execute("SELECT payload FROM pipeline_state WHERE key='sandbox_pool_operator_checks'").fetchone()
        checks=json.loads(record[0]) if record else []
        checks=[item for item in checks if item.get('sandbox_id')!=value['sandbox_id']]
        db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                   ('sandbox_pool_operator_checks',canonical(checks)))
        record=db.execute("SELECT payload FROM pipeline_state WHERE key='sandbox_pool_cleanup'").fetchone()
        cleanup=json.loads(record[0]) if record else []
        for entry in cleanup:
            if entry.get('sandbox_id')==value['sandbox_id']:
                entry.pop('operator_check',None)
                if isinstance(entry.get('cleanup'),dict):
                    entry['cleanup'].pop('operator_check',None)
                    for outcome in entry['cleanup'].get('agent_cleanup',[]):
                        outcome.pop('operator_check',None)
                        outcome['cleanup_attempts']=0
                        outcome.pop('cleanup_started_at',None)
                        for field in ('not_ready_pending','not_ready_retries','next_at'):
                            outcome.pop(field,None)
                # A later identical check is still a new acknowledgement, even
                # if the clock and the other entry contents have not changed.
                entry['operator_check_acknowledged']=event
        db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                   ('sandbox_pool_cleanup',canonical(cleanup)))
        db.execute('INSERT INTO control_events VALUES(?,?)',(event,canonical(value)))


def clear_task_operator_check(ledger,value,secret):
    """Apply a signed operator acknowledgement to one task cleanup check."""
    require(bool(secret),'Recovery verification key is not configured')
    require(set(value)=={'schema_version','task_id','reason','check_digest','row_revision','signature'} and
            value['schema_version']==1,'Invalid task cleanup acknowledgement')
    require(isinstance(value['task_id'],str) and value['task_id'].strip() and
            isinstance(value['reason'],str) and value['reason'].strip(),
            'Task cleanup acknowledgement needs task and reason')
    signed={k:v for k,v in value.items() if k!='signature'}
    signature=hmac.new(secret.encode(),canonical(signed).encode(),hashlib.sha256).hexdigest()
    require(isinstance(value['signature'],str) and hmac.compare_digest(signature,value['signature']),
            'Cleanup acknowledgement signature failed')
    event=digest(value)
    with ledger.tasks.tx():
        db=ledger.tasks.db
        if db.execute('SELECT 1 FROM control_events WHERE id=?',(event,)).fetchone():return
        binding=cleanup_check_binding(ledger.tasks,task_id=value['task_id'])
        require(value['check_digest']==binding['check_digest'],'Cleanup operator check changed')
        require(type(value['row_revision']) is int and value['row_revision']==binding['row_revision'],
                'Task cleanup row revision changed')
        row=ledger.tasks.get(value['task_id'])
        data=dict(row['data']);cleanup=dict(data.get('cleanup') or {})
        for field in ('operator_check','transport_retries','next_at','transport_error','transport_error_class',
                      'not_ready_pending','not_ready_retries'):
            cleanup.pop(field,None)
        cleanup['cleanup_attempts']=0
        cleanup['operator_check_acknowledged']=event
        cleanup.pop('cleanup_started_at',None)
        data['cleanup']=cleanup
        recheck.clear(ledger.tasks,'retire',row['id'])
        ledger.tasks._update(row['id'],row['revision'],row['state'],data)
        db.execute('INSERT INTO control_events VALUES(?,?)',(event,canonical(value)))


def _firstcontact_send_possible(tasks, task_id):
    from types import SimpleNamespace
    from . import send_journal
    if tasks.delivery_attempted(task_id):
        return True
    entries = send_journal.entries(SimpleNamespace(tasks=tasks))
    barrier = send_journal.native('barrier', entries=[entry for _, entry in entries])
    return barrier['block_all'] or task_id in barrier['blocked_tasks']


def rederive_firstcontact(tasks, value, secret):
    from .note_chain import call_native
    require(isinstance(value, dict) and isinstance(value.get('task_id'), str), 'Invalid first-contact request')
    event = digest(value)
    with tasks.tx():
        row = tasks.get(value['task_id'])
        seen = tasks.db.execute('SELECT 1 FROM control_events WHERE id=?', (event,)).fetchone()
        result = call_native({'schema': 'outreach.firstcontact-rederive.v1', 'row': row,
                              'delivery_attempted': _firstcontact_send_possible(tasks, row['id']),
                              'envelope': value, 'key': secret, 'seen': bool(seen)},
                             program='outreach-creation-recovery', label='First-contact rederivation')
        require('error' not in result, result.get('error'))
        if result.get('replay'):
            return
        require(result['state'] == 'superseded' and set(result['edit']) == {'firstcontact_rederive', 'rederive_reason'},
                'Invalid first-contact edit')
        tasks._update(row['id'], row['revision'], result['state'], {**row['data'], **result['edit']})
        tasks.db.execute('INSERT INTO control_events VALUES(?,?)', (event, canonical(value)))


def requeue_failed_task(ledger,value,secret):
    """Apply an exact, operator-signed restart only in the serialized writer."""
    require(bool(secret),'Recovery verification key is not configured')
    require(set(value)=={'schema_version','task_id','request_hash','failed_revision','reason','signature'}
            and value['schema_version']==1,'Invalid failed-task recovery request')
    signed={k:v for k,v in value.items() if k!='signature'}
    signature=hmac.new(secret.encode(),canonical(signed).encode(),hashlib.sha256).hexdigest()
    require(isinstance(value['signature'],str) and hmac.compare_digest(signature,value['signature']),
            'Recovery request signature failed')
    require(isinstance(value['reason'],str) and value['reason'].strip(),'Recovery request needs a reason')
    event=digest(value)
    with ledger.tasks.tx():
        if ledger.tasks.db.execute('SELECT 1 FROM control_events WHERE id=?',(event,)).fetchone():return
        row=ledger.tasks.get(value['task_id'])
        require(row['request_hash']==value['request_hash'],'Requeue request hash changed')
        require(row['state']=='failed','Only failed tasks may be requeued')
        require(type(value['failed_revision']) is int and row['revision']==value['failed_revision'],
                'Failed task revision changed')
        data=row['data']
        effects=[k for k in ('draft_intent','draft_receipt','sent_receipt','mathesis_delivery','publication_receipt') if data.get(k)]
        require(not effects,'Failed task already has external effects; reconcile them instead: '+', '.join(effects))
        queued={'execution_history':[*data.get('execution_history',[]),data],
                'execution_restart':'operator-'+event[:16]}
        ledger.tasks._update(row['id'],row['revision'],'queued',queued)
        ledger.tasks.db.execute('INSERT INTO control_events VALUES(?,?)',(event,canonical(value)))


def staging_requeue_plan(tasks, row, value, secret, *, seen=False):
    """Pass the current row and physical lineage order to the native recovery gate."""
    from .note_chain import call_native
    plan = call_native({
        'schema': 'outreach.staging-requeue.v1', 'row': row, 'envelope': value, 'key': secret,
        'seen': seen, 'delivery_attempted': tasks.delivery_attempted(row['id']),
        'rows': [] if seen else tasks.lane_rows(line_from=row),
    }, program='outreach-creation-recovery', label='Staging requeue')
    require('error' not in plan, plan.get('error'))
    require(plan == {'replay': True} if seen else
            plan.get('state') == 'queued' and set(plan['data']) == {'execution_history', 'execution_restart'},
            'Invalid staging requeue plan')
    return plan


def requeue_held_staging_task(ledger, value, secret):
    require(isinstance(value, dict) and isinstance(value.get('task_id'), str), 'Invalid staging requeue request')
    tasks = ledger.tasks
    event = digest(value)
    with tasks.tx():
        seen = tasks.db.execute('SELECT 1 FROM control_events WHERE id=?', (event,)).fetchone()
        row = tasks.get(value['task_id'])
        plan = staging_requeue_plan(tasks, row, value, secret, seen=bool(seen))
        if plan.get('replay'):
            return
        tasks._update(row['id'], row['revision'], plan['state'], plan['data'])
        tasks.db.execute('INSERT INTO control_events VALUES(?,?)', (event, canonical(value)))


def runtime_requeue(data):
    queued=requeue(data)
    queued['capacity_retries']=data.get('capacity_retries',0)
    queued['runtime_retries']=data.get('runtime_retries',0)+1
    return queued


def requeue(data):
    return {**{k:v for k,v in data.items() if k.startswith('credit_') or k in {'sandbox_failures','sandbox_failure_history','workflow_binding','runtime_retries','admission_rejections','admission_errors','admission_history'} or
               (data.get('execution_restart') and k in EXECUTION_RESTART_FIELDS)},
            'capacity_retries':data.get('capacity_retries',0)+1,
            'previous_operations':[*data.get('previous_operations',[]),
                                   {'operation_id':data.get('operation_id'),'create_key':data.get('create_key')}]}


def workspace_requeue(data):
    """A refused Workspace needs another target, not a capacity retry."""
    return {**{k:v for k,v in data.items() if k in
               {'sandbox_failures','sandbox_failure_history','capacity_retries','runtime_retries','thread_inputs','resolution_retries','workflow_binding',
                'admission_rejections','admission_errors','admission_history'} or k.startswith('credit_') or
               (data.get('execution_restart') and k in EXECUTION_RESTART_FIELDS)},
            'previous_operations':[*data.get('previous_operations',[]),
                                   {'operation_id':data.get('operation_id'),'create_key':data.get('create_key')}]}


def sandbox_failure(ledger,cma,row,pool=None):
    """Retain the failed execution evidence, never replay a collected result."""
    data=dict(row['data'])
    if data.get('result') is not None:return False
    stalled=(pool and data.get('pool_create') and not data.get('workspace_id') and
             row['state'] in {'provisioning','provision-unknown'} and pool.creation_stalled(row))
    if stalled:pool.record_capacity_failure(row)
    sid=data.get('sandbox_id') or data.get('pool_sandbox_id') or data.get('owned_sandbox_id')
    agent={}
    if data.get('agent_id'):
        path='/api/v1/agents/'+data['agent_id']
        command=pending_turn(data) if row['state'] in {'admitting','admission-unknown'} else None
        if command and failure_code(command.get('error'))=='runtime_lost':
            tick=getattr(ledger,'tick',None)
            clock=tick.clock if tick else time.monotonic
            deadline=min(clock()+30,tick.limit()) if tick else clock()+30
            if clock()>=deadline:return True
            with artifact_io_budget(clock,deadline):
                agent=cma.request(path)
            if turn_admission_stopped(ledger,row,agent_status=agent.get('status')):return True
            if tick and clock()>=tick.limit():return True
        else:
            agent=cma.request(path)
        sid=sid or (agent.get('sandbox') or {}).get('id')
    known_failed=next((e for e in pool.failed if e['sandbox_id']==sid),None) if pool and isinstance(pool.failed,list) else None
    sandbox=({'status':'failed'} if known_failed else pool.observed[sid]
             if pool and isinstance(pool.observed,dict) and sid in pool.observed else cma.request('/api/v1/sandboxes/'+sid) if sid else {})
    if not stalled and sandbox.get('status')!='failed' and agent.get('status')!='failed':return False
    from .sandbox_pool import runtime_corrupt
    corrupt=runtime_corrupt(agent)
    if sid and pool and (sandbox.get('status')=='failed' or corrupt or stalled):
        pool.failed_entry(sid,data.get('workspace_id'),corrupt,
                          stalled='provisioning' if stalled else None, group=pool.group(row))
    key='outreach-sandbox-failure-'+row['request_hash']+'-'+str(data.get('sandbox_failures',0))
    data['sandbox_failure_intent']={'sandbox_id':sid,'agent_id':data.get('agent_id'),'key':key}
    row=ledger.tasks.update(row['id'],row['revision'],row['state'],data)
    cma_journal.checkpoint(ledger,'sandbox-failure',key,row)
    if data.get('agent_id') and sandbox.get('status')!='failed':
        inputs_bundle.delete_bundle(cma,data,task=row['id'],tick=getattr(ledger,'tick',None))
    cleanup=cma.retire(data['agent_id'],key,
        sid if sandbox.get('status')=='failed' and not (known_failed or {}).get('lifecycle_stall') else None) if data.get('agent_id') else {}
    history=[*data.get('sandbox_failure_history',[]),{'sandbox_id':sid,'agent_id':data.get('agent_id'),
             'create_key':data.get('create_key'),'operation_id':data.get('operation_id'),'cleanup':cleanup,
             'failure':({'class':'sandbox_creation_stalled',
                         'started_at':data.get('pool_create_started_at',row['updated'])}
                        if stalled else sandbox.get('failure') or agent.get('failure'))}]
    count=data.get('sandbox_failures',0)
    if count<2:
        queued=workspace_requeue(data)
        queued.update(sandbox_failures=count+1,sandbox_failure_history=history)
        ledger.tasks.update(row['id'],row['revision'],'queued',queued)
    else:
        data.update(cleanup=cleanup,sandbox_failure_history=history,error_class='sandbox-failed',
                    reason='CMA Sandbox/Agent failed; recovery limit reached',
                    recovery={'status':'needs-operator','error_class':'sandbox-failed','attempts':count})
        ledger.tasks.update(row['id'],row['revision'],'failed',data)
    ledger.save()
    return True


def rejection_detail(exc):
    body=getattr(exc,'body',None)
    if body is None and hasattr(exc,'read'):
        body=exc.read().decode('utf-8',errors='replace')
    return {'status':getattr(exc,'code',None),'body':body if body is not None else str(exc)}


def admission_rejected(ledger,cma,row,exc):
    data=dict(row['data'])
    history=data.setdefault('admission_errors',[])
    if exc is not None:
        history.append(rejection_detail(exc))
        data['admission_rejection_ticks']=data.get('admission_rejection_ticks',0)+1
    row=ledger.tasks.update(row['id'],row['revision'],'admission-unknown',data)
    key='outreach-admission-retire-'+row['request_hash']+'-'+str(data.get('admission_rejections',0))
    cma_journal.checkpoint(ledger,'admission-rejected',key,row)
    if data['admission_rejection_ticks']<3:return row
    inputs_bundle.delete_bundle(cma,data,task=row['id'],tick=getattr(ledger,'tick',None))
    data['cleanup']=cma.retire(data['agent_id'],key,
        data.get('owned_sandbox_id'),previous=data.get('cleanup'),now=ledger.tasks.clock())
    if not data['cleanup'].get('deleted'):
        return ledger.tasks.update(row['id'],row['revision'],row['state'],data)
    count=data.get('admission_rejections',0)
    if count<2 or (len(data.get('prompt',''))>PROMPT_MAX_CHARACTERS and not data.get('prompt_offload')):
        queued=workspace_requeue(data)
        queued.update(admission_rejections=count+1,admission_errors=history,
                      admission_history=[*data.get('admission_history',[]),data])
        state='queued';data=queued
    else:
        state='failed'
        data.update(error_class='admission-rejected',reason='CMA admission rejected; operator recovery required',
                    recovery={'status':'needs-operator','error_class':'admission-rejected',
                              'attempts':count,'suggested_exit':'rewrite-task'})
    row=ledger.tasks.update(row['id'],row['revision'],state,data)
    ledger.save(force=True)
    return row


def runtime_guard(ledger,cma,row,response,config):
    data=json.loads(json.dumps(row['data']));now=ledger.tasks.clock()
    guard=data.setdefault('runtime_guard',{})
    if guard.get('response_id')!=data['response_id']:
        guard={ 'response_id':data['response_id'],'started_at':response.get('created_at') or data.get('response_started_at',row.get('updated',now))}
        data['runtime_guard']=guard
    tokens=(response.get('usage') or {}).get('input_tokens',0) or 0
    limits=config.get('runtime_guard',{})
    steer=guard.get('steer')
    kind=None
    if steer and 'receipt' in steer:
        if now-steer['at']>=7200 or tokens-steer['input_tokens']>=2000000:kind='cancel'
    elif now-guard['started_at']>=limits.get('max_hours',8)*3600 or tokens>=limits.get('max_input_tokens',5000000):
        kind='steer'
    if kind:
        attempts=guard.setdefault('controls',[])
        for _ in range(5):
            pending=next((a for a in reversed(attempts) if a['kind']==kind and a['status']=='pending'),None)
            if pending is None:
                if kind in guard and 'receipt' in guard[kind]:break
                observed=cma.controls(data['agent_id'],data['response_id'])
                target=observed.get('target')
                if not target or target.get('response_id')!=data['response_id']:break
                command={'type':kind}
                if kind=='steer':
                    command['text']=(
                        'Stop exploring now. Before returning the task JSON, pack the unfinished working '
                        'files needed to resume into one archive below deliverables/ with role "checkpoint". '
                        'Include an internal manifest of member paths, sizes in bytes and SHA-256 values. '
                        'Loose checkpoint files are not accepted. List the archive and any final deliverables in artifacts with '
                        'release_tag outreach-task-<task_id> and exact name, agent_path, bytes and SHA-256 '
                        'as for a completed result. '
                        'If the task is unfinished, return outcome=hold with packet=null and report '
                        'what was verified and the precise remaining gap. The next Agent needs these '
                        'Release artifacts to restore the work.')
                pending={'kind':kind,'key':'outreach-guard-'+row['request_hash']+'-'+data['response_id']+'-'+kind+'-'+str(len(attempts)),
                         'body':{'turn_sequence':target['turn_sequence'],'expected_agent_revision':observed['agent_revision'],'command':command},
                         'status':'pending','at':now,'input_tokens':tokens}
                attempts.append(pending)
            row=ledger.tasks.update(row['id'],row['revision'],row['state'],data)
            ledger.save(force=True)
            try:receipt=cma.control(data['agent_id'],data['response_id'],pending['body'],pending['key'])
            except Exception as exc:
                detail=rejection_detail(exc);pending['error']=detail
                if detail['status']==409 and any(code in str(detail['body']) for code in ('response_control_conflict','response_control_not_admitted')):
                    pending['status']='conflict'
                    row=ledger.tasks.update(row['id'],row['revision'],row['state'],data);ledger.save(force=True)
                    continue
                row=ledger.tasks.update(row['id'],row['revision'],row['state'],data);ledger.save(force=True)
                return row
            pending.update(status='admitted',receipt=receipt)
            guard[kind]=dict(pending)
            break
    if not kind:return row
    if data!=row['data']:
        row=ledger.tasks.update(row['id'],row['revision'],row['state'],data);ledger.save(force=True)
    return row


def failure_code(error):
    return str(error.get('code') or '').lower() if isinstance(error,dict) else ''


def transport_failure(response):
    error=response.get('error') or {}
    return (response['status']=='failed' and isinstance(error,dict) and
            failure_code(error)=='agent_turn_failed' and
            any(s in str(error.get('message') or '').lower() for s in
                ('stream disconnected','transport error','network error','connection reset',
                 'connection aborted','connection lost','broken pipe','unexpected eof',
                 'error sending request for url','error trying to connect','dns error')))


def credit_failure(response):
    error=response.get('error') or {}
    code=failure_code(error)
    return (code=='insufficient_credits' or code=='agent_turn_failed' and
            any(s in str(error.get('message') or '').lower() for s in
                ('insufficient_credits','402 payment required')))


REQUEST_TOO_LARGE=re.compile(r'\b413\b|\b(?:request(?: body)?|payload|input|prompt)(?: is)?[ _-]too[ _-]large\b|'
                             r'\bcontext[ _-]length[ _-]exceeded\b')


def execution_failure_class(error):
    """Classify terminal execution errors, never uncertain API observations."""
    if not isinstance(error,dict):return 'rate-limit' if transient_http_status(error) else 'unknown'
    code=failure_code(error)
    message=str(error.get('message') or '').lower()
    if credit_failure({'error':error}):return 'credit'
    if code in {'rate_limit_exceeded','rate_limit_error','upstream_rate_limited',
                'upstream_unavailable','upstream_timeout'} or (code=='agent_turn_failed' and
            any(s in message for s in ('429 too many requests','rate limit','rate_limit'))):
        return 'rate-limit'
    # Transient refusals that retry safely with backoff: CMA reports the prompt
    # was never written to the retired connection, or billing asks for a retry.
    if code=='input_not_written' or (code=='agent_turn_failed' and
            'billing settlement is busy' in message):
        return 'rate-limit'
    # CMA platform outages before the agent did any work (observed 2026-11-06:
    # security_readiness_unavailable behind an upstream 503) retry with backoff.
    if code=='agent_turn_failed' and ('security_readiness_unavailable' in message or
            '503 service unavailable' in message):
        return 'rate-limit'
    # CMA could not finish an admitted command within its queue window
    # (TUM reply 2026-11-08); the same Agent retries the turn with backoff.
    if code=='agent_command_queue_timeout':
        return 'rate-limit'
    if code in {'','http_error','agent_turn_failed'} and transient_http_status(error):
        return 'rate-limit'
    continuation=code in {'agent_turn_failed','runtime_lost','provider_turn_failed','agent_turn_no_progress'}
    if (code=='agent_log_capacity_exceeded' or REQUEST_TOO_LARGE.search(code) or
            error.get('http_status',error.get('status'))==413 or
            (continuation or code in {'','http_error'}) and REQUEST_TOO_LARGE.search(message)):
        return 'request-too-large'
    if transport_failure({'status':'failed','error':error}):return 'network'
    if continuation:return 'turn-failed'
    return 'unknown'


def failure_exit(error_class):
    return {'rate-limit':'retry-later','credit':'retry-later',
            'network':'local-codex','request-too-large':'local-codex'}.get(error_class,'rewrite-task')


def transient_http_status(error):
    """Recognize saved urllib errors as well as structured HTTP failures."""
    status=getattr(error,'code',None)
    if isinstance(error,dict):status=error.get('http_status',error.get('status'))
    if type(status) is int:return status if status in TRANSIENT_HTTP else None
    message=error.get('message','') if isinstance(error,dict) else str(error or '')
    match=re.search(r'\bHTTP(?:\s+Error)?\s*:?\s*(\d{3})\b',message,re.IGNORECASE)
    return int(match[1]) if match and int(match[1]) in TRANSIENT_HTTP else None


def saved_http_failure(data):
    return next((message for key in ('last_error','reason')
                 if transient_http_status(message:=data.get(key))),None)


def rate_limit_budget(config):
    limit=config.get('recovery',{}).get('rate_limit_max_attempts',RATE_LIMIT_RETRIES)
    return limit if type(limit) is int and limit>=0 else RATE_LIMIT_RETRIES


def retry_delay(attempt):
    return min(3600,60*2**min(attempt-1,6))


def transport_error_class(exc):
    status=getattr(exc,'code',None)
    return ('rate-limit' if type(status) is int and status in TRANSIENT_HTTP else
            'network' if not isinstance(exc,HTTPError) and status is None and
            isinstance(exc,(URLError,TimeoutError,ConnectionError)) else None)


def recover_cleanup_transport_exception(ledger,row,exc,config):
    """Back off retirement alone, preserving every execution/workflow field."""
    error_class=transport_error_class(exc)
    if error_class is None:return False
    data=dict(row['data']);cleanup=dict(data.get('cleanup') or {})
    attempts=cleanup.get('transport_retries',0)+1
    limit=rate_limit_budget(config) if error_class=='rate-limit' else TRANSPORT_RETRIES
    cleanup.update(transport_retries=attempts,transport_error_class=error_class,
                   transport_error=type(exc).__name__+': '+str(exc)[:300])
    if attempts<=limit:
        cleanup['next_at']=ledger.tasks.clock()+retry_delay(attempts)
    else:
        cleanup.pop('next_at',None)
        cleanup['operator_check']={'kind':'cma-agent-cleanup','agent_id':data.get('agent_id'),
            'reason':'Agent retirement transport retries exhausted; reconcile the original handle'}
    data['cleanup']=cleanup
    ledger.tasks.update(row['id'],row['revision'],row['state'],data);ledger.save()
    return True


def recover_transport_exception(ledger,row,exc,config,retry_state=None):
    """Retry an observation with its original handles/keys, never a new turn.

    An HTTP refusal or lost response does not prove that a create/admit failed.
    Exhaustion retains those handles for reconciliation and prevents cleanup.
    This helper is confined to CMA execution; delivery adapters own their retries.
    """
    error_class=transport_error_class(exc)
    state=retry_state or row['state']
    allowed_states={'provisioning','provision-unknown','admitting','admission-unknown','running'}
    if error_class is None or state not in allowed_states:
        return False
    data=dict(row['data'])
    counter='rate_limit_retries' if error_class=='rate-limit' else 'transport_retries'
    attempts=data.get(counter,0)
    limit=rate_limit_budget(config) if error_class=='rate-limit' else TRANSPORT_RETRIES
    message=type(exc).__name__+': '+str(exc)[:300]
    recovery={'scope':'observation','error_class':error_class,'attempts':attempts,
              'suggested_exit':'retry-later','retry_state':state}
    data.update(last_error=message,recovery=recovery)
    if attempts<limit:
        attempts+=1;data[counter]=attempts
        recovery.update(status='retry-scheduled',attempts=attempts,
                        next_at=ledger.tasks.clock()+retry_delay(attempts),
                        reason='Reconcile the original CMA operation/command/response')
        state={'provisioning':'provision-unknown','admitting':'admission-unknown'}.get(state,state)
    else:
        state='failed'
        recovery.update(status='needs-operator',suggested_exit='local-codex',
                        reason='CMA transport retry limit reached; reconcile original handles before recovery')
        data['reason']=recovery['reason']
    # No external effect follows this update. The tick flushes it; the next
    # create/admit still requires its usual forced intent checkpoint.
    ledger.tasks.update(row['id'],row['revision'],state,data);ledger.save()
    return True


def observation_recovered(data):
    recovery=data.get('recovery',{})
    if recovery.get('scope')!='observation' or recovery.get('status')!='retry-scheduled':return False
    data['recovery']={**recovery,'status':'recovered'}
    data.pop('last_error',None)
    return True


EXECUTION_RESTART_FIELDS={'recovery','execution_history','execution_restart','prompt',
                          'source_staging_retries',
                          'rate_limit_retries','transport_retries','thread_inputs',
                          'mailbox_history','resolution_retries','workflow_binding'}


def agent_retired(data):
    """A stopped or deleted Agent accepts no new turn; retries need a new Agent."""
    cleanup=data.get('cleanup') or {}
    return bool(cleanup.get('deleted') or cleanup.get('stopped'))


def execution_restart(row,data,prompt,label):
    """Preserve the retired Agent's exact evidence and restart under new lifecycle keys."""
    history=[*data.get('execution_history',[]),
             {k:v for k,v in row['data'].items() if k!='execution_history'}]
    data={k:v for k,v in data.items() if k in EXECUTION_RESTART_FIELDS or
          k.startswith('credit_') or k in {'capacity_retries','previous_operations'}}
    data.update(prompt=prompt,execution_history=history,execution_restart=label)
    return data


def recover_execution_failure(ledger,row,response,config):
    """Checkpoint a bounded retry, or make terminal failure actionable."""
    data=dict(row['data']);error=response.get('error')
    error_class=('runtime-guard' if any(c['kind']=='cancel' for c in
                 data.get('runtime_guard',{}).get('controls',[])) else execution_failure_class(error))
    plan=None
    if error_class=='turn-failed' and response.get('status')=='failed':
        from .note_chain import call_native
        plan=call_native({
            'schema':'outreach.turn-recovery.v1','now':ledger.tasks.clock(),
            'data':{k:data[k] for k in ('agent_id','response_id','turn_continuations','turn_commands',
                                         'cleanup','runtime_guard') if k in data},
            'response':{'status':'failed','error':error},'recovery':config.get('recovery',{})},
            program='outreach-creation-recovery',label='Turn recovery')
        if plan is None:error_class='unknown'
    if plan is not None:
        require(plan and plan['state'] in {'admitting','failed'},'Invalid continuation decision')
        data.pop('last_error',None);data.pop('reason',None)
        data.update(plan['fields'])
        row=ledger.tasks.update(row['id'],row['revision'],plan['state'],data)
        ledger.save(force=True)
        if row['state']=='admitting':
            print('turn-continue',row['id'],'n='+str(data['turn_continuations']),file=sys.stderr,flush=True)
        elif data['recovery']['suggested_exit']=='rewrite-task':
            print('turn-continue-exhausted',row['id'],file=sys.stderr,flush=True)
        return row
    counter='rate_limit_retries' if error_class=='rate-limit' else 'transport_retries'
    attempts=data.get(counter,0) if error_class in {'rate-limit','network'} else 0
    limit=rate_limit_budget(config)
    if error_class=='network':limit=TRANSPORT_RETRIES
    recovery={'status':'needs-operator','error_class':error_class,'attempts':attempts,
              'suggested_exit':failure_exit(error_class)}
    data.update(response_status=response.get('status','failed'),response_error=error,recovery=recovery)
    # No generic context reduction has been verified: full correspondence and
    # exact prior results can be required evidence. Never truncate them blindly.
    reason={'request-too-large':'CMA HTTP 413; no verified safe context reduction; local takeover required',
            'unknown':'CMA execution failed; inspect the original error and rewrite the task'}.get(
                error_class,'CMA '+error_class+' retry limit reached; operator recovery required')
    command=response_command(data) if data.get('response_id') else data
    prompt=command.get('prompt')
    lost_context=(agent_retired(data) and prompt!=data.get('prompt'))
    retry=(error_class in {'rate-limit','network'} and attempts<limit and bool(prompt)
           and bool(data.get('response_id')) and bool(data.get('agent_id')) and not lost_context)
    if retry:
        attempts+=1
        data.pop('last_error',None);data.pop('reason',None)
        recovery.update(status='retry-scheduled',attempts=attempts,
                        next_at=ledger.tasks.clock()+(retry_delay(attempts)
                                                     if error_class=='rate-limit' else 0),
                        reason='Retry the terminal CMA '+error_class+' failure')
        data[counter]=attempts
        if agent_retired(data):
            # The Agent is stopped or gone. Preserve its exact evidence, then use a
            # distinct lifecycle key; a retired Agent's create key cannot recover it.
            data=execution_restart(row,data,prompt,error_class+'-'+str(attempts))
            state='queued'
        elif error_class=='network':
            # Keep the established transport command/key and prompt semantics.
            row=ledger.tasks.update(row['id'],row['revision'],row['state'],
                                    {**data,'transport_retries':attempts-1})
            return queue_transport_retry(ledger,row,response)
        else:
            retry_command={'command_key':'outreach-command-'+row['request_hash']+'-rate-limit-'+str(attempts),
                           'source_response_id':data['response_id'],'error':error,'prompt':prompt}
            data['rate_limit_commands']=[*data.get('rate_limit_commands',[]),retry_command]
            state='admitting'
    else:
        if error_class in {'rate-limit','network'} and not (prompt and data.get('agent_id') and data.get('response_id')):
            reason='CMA retry lacks its original prompt or handles; reconcile the task locally'
            recovery['suggested_exit']='local-codex'
        elif lost_context:
            reason='Original Agent retired; correction context requires local takeover'
            recovery['suggested_exit']='local-codex'
        recovery['reason']=reason
        data['reason']=reason;state='failed'
    row=ledger.tasks.update(row['id'],row['revision'],state,data)
    ledger.save(force=True)
    return row


def reclassified_retry(data):
    """Only legacy message matches can reopen a parked unknown failure."""
    recovery=data.get('recovery') or {}
    if recovery.get('status')!='needs-operator' or recovery.get('error_class')!='unknown':return False
    error=data.get('response_error')
    code=failure_code(error)
    if code not in {'','http_error','agent_turn_failed'}:return False
    message=error.get('message') if isinstance(error,dict) else error
    return bool(saved_http_failure(data) or
                execution_failure_class({'code':code,'message':message or ''})=='rate-limit')


def recover_execution_failures(ledger,cma,config,*,rows=None):
    """One pass per legacy row, before cleanup; scheduled retries keep their keys."""
    rows=[r for r in (ledger.tasks.all() if rows is None else rows) if r['state']=='failed' and
          (not r['data'].get('recovery') or r['data']['recovery']['status']=='lookup-pending' or
           reclassified_retry(r['data'])) and
          (r['data'].get('response_error') is not None or
           saved_http_failure(r['data']) or
           (r['data'].get('response_id') and
            (r['data'].get('reason')=='Original CMA response ended failed' or
             str(r['data'].get('last_error') or r['data'].get('reason','')).startswith('HTTPError:'))))]
    for row in units(ledger,'execution-recovery',rows):
        data=dict(row['data']);error=data.get('response_error')
        http_error=saved_http_failure(data)
        if http_error:
            # Mail/Mathesis effects belong to their own receipt/reconcile paths.
            if any(key in data for key in ('result','draft_intent','draft_receipt','sent_receipt','mathesis_delivery')):continue
            data['http_observation_failure']=http_error
            data.pop('last_error',None);data.pop('reason',None)
            if execution_failure_class(error)=='unknown':
                error=None  # Re-read the original response, not the HTTP observation.
            if not data.get('response_id'):
                state=('admission-unknown' if data.get('agent_id') and data.get('prompt') and
                       data.get('command_key') else 'provision-unknown' if data.get('operation_id') or
                       (data.get('create_key') and data.get('create_body')) else None)
                row=ledger.tasks.update(row['id'],row['revision'],'failed',data)
                if state:
                    exc=HTTPError('saved-observation',transient_http_status(http_error),http_error,{},None)
                    recover_transport_exception(ledger,row,exc,config,retry_state=state)
                else:
                    data.update(reason='Transient HTTP failure lacks original CMA handles; reconcile locally',
                                recovery={'scope':'observation','status':'needs-operator','error_class':'rate-limit','attempts':0,
                                          'suggested_exit':'local-codex'})
                    ledger.tasks.update(row['id'],row['revision'],'failed',data);ledger.save(force=True)
                continue
            row=ledger.tasks.update(row['id'],row['revision'],'failed',data)
        if (data.get('reason')=='Original CMA response ended failed' and data.get('agent_id') and
                data.get('response_id') and not data.get('credit_checked')):continue
        if error is None:
            try:response=cma.response(data['response_id'])
            except Exception as exc:
                if http_error and recover_transport_exception(ledger,row,exc,config,retry_state='running'):continue
                data.update(recovery={'status':'lookup-pending','error_class':'unknown','attempts':0,
                                     'suggested_exit':'retry-later','reason':'Read the original CMA response'},
                            last_error='Execution recovery lookup: '+type(exc).__name__+': '+str(exc)[:300])
                ledger.tasks.update(row['id'],row['revision'],'failed',data);ledger.save();continue
            if response.get('status')!='failed':
                # A read/admission observation failed, not necessarily the turn.
                # Reconcile through the original response, without another POST.
                data.pop('recovery',None)
                data.pop('last_error',None);data.pop('reason',None)
                ledger.tasks.update(row['id'],row['revision'],'running',data);ledger.save();continue
            error=response.get('error')
        # Rows without a recovery record (including legacy response lookups)
        # must not acquire a new retry policy merely by upgrading the engine.
        if failure_code(error) in {'runtime_lost','provider_turn_failed','agent_turn_no_progress',
                                   'upstream_rate_limited','upstream_unavailable','upstream_timeout'}:
            if data.get('response_error')!=error or data.get('recovery',{}).get('status')=='lookup-pending':
                data.update(response_error=error,recovery={'status':'needs-operator','error_class':'unknown',
                            'attempts':0,'suggested_exit':'rewrite-task'})
                ledger.tasks.update(row['id'],row['revision'],'failed',data);ledger.save()
            continue
        if credit_failure({'error':error}):
            if http_error:
                data.update(reason='Original CMA response ended failed',response_error=error)
                data.pop('credit_checked',None);data.pop('recovery',None)
                ledger.tasks.update(row['id'],row['revision'],'failed',data);ledger.save()
            continue  # Billing has its own probe gate.
        recover_execution_failure(ledger,row,{'status':'failed','error':error},config)


class CreditGate:
    """A durable single probe; uncertain admissions keep their original intent."""
    def __init__(self,ledger,config):
        self.ledger=ledger;self.config=config;self.stopped=False
        self.parked = set()
        record=ledger.tasks.db.execute("SELECT payload FROM pipeline_state WHERE key='credit_block'").fetchone()
        self.block=json.loads(record[0]) if record else None

    def save(self):
        if self.block:
            self.ledger.tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                                         ('credit_block',canonical(self.block)))
        else:self.ledger.tasks.db.execute("DELETE FROM pipeline_state WHERE key='credit_block'")

    def observe(self,task_id):
        if not self.block:
            self.block={'since':self.ledger.tasks.clock(),'last_probe_at':None,'probe_task':None}
        if self.block['probe_task']==task_id:self.block['probe_task']=None
        self.stopped=True  # Even a later successful probe cannot reopen this tick.
        self.save()

    def settled(self,task_id):
        if self.block and self.block['probe_task']==task_id:
            self.block=None;self.save()

    def park(self, task_id):
        self.parked.add(task_id)
        if self.block and self.block.get('probe_task') == task_id:
            self.block['probe_task'] = None
            self.save()

    def accepted(self,row,response):
        """A billing refusal arrives as a prompt failure. A probe turn still in
        progress well after admission has passed the billing check, so the
        gate opens without waiting for the whole turn (2026-11-03: one long
        Mathesis turn held every admission for hours)."""
        if (self.block and self.block.get('probe_task')==row['id'] and response.get('status')=='in_progress'
                and self.block.get('last_probe_at') is not None
                and self.ledger.tasks.clock()-self.block['last_probe_at']>=CREDIT_PROBE_ACCEPT):
            self.block=None;self.save()

    @recording.credit_decision
    def allow(self,row,*,reserve=True):
        if self.stopped or row['id'] in self.parked:return False
        if not self.block:return True
        if self.block['probe_task']:return self.block['probe_task']==row['id']
        waiting=[r for r in self.ledger.tasks.all() if r['state']=='credit-wait'
                 and r['id'] not in self.parked
                 and not r['data'].get('credit_retry_exhausted')
                 and self.config['kinds'].get(r['kind'],False)]
        oldest=min(waiting,key=lambda r:r['data'].get('credit_wait_since',r['updated']),default=None)
        if oldest is None and row['state']=='queued':
            # No retained Agent can probe (e.g. recovered tasks whose Agents were
            # already deleted): the first queued task in dispatch order probes.
            if reserve:self.probe(row)
            return True
        return bool(oldest and oldest['id']==row['id'])

    def probe(self,row):
        if self.block and not self.block['probe_task']:
            self.block.update(last_probe_at=self.ledger.tasks.clock(),probe_task=row['id'])
            self.save()  # The caller force-saves before create/admit.


COMMAND_LISTS=('credit_commands','transport_commands','rate_limit_commands','turn_commands','repairs')


def admission_command(data):
    for key in COMMAND_LISTS:
        if data.get(key) and not data[key][-1].get('response_id'):return data[key][-1]
    return data


def pending_turn(data):
    commands=data.get('turn_commands')
    if commands and commands[-1] is admission_command(data):return commands[-1]


def turn_admission_stopped(ledger,row,**observation):
    from .note_chain import call_native
    data=row['data']
    decision=call_native({'schema':'outreach.turn-admission.v1','recovery':data.get('recovery',{}),
                          **observation},program='outreach-creation-recovery',label='Turn admission')
    if decision in ('continue','unhandled'):return False
    if decision=='defer':return True
    require(isinstance(decision,dict) and decision['recovery']['status']=='needs-operator',
            'Invalid continuation retirement decision')
    ledger.tasks.update(row['id'],row['revision'],'failed',{**data,**decision})
    ledger.save(force=True)
    return True


def response_command(data):
    return next((c for key in COMMAND_LISTS for c in data.get(key,[])
                 if c.get('response_id')==data['response_id']),data)


def queue_credit_retry(ledger,row,response):
    data=dict(row['data']);attempt=data.get('credit_retries',0)+1
    data.pop('last_error',None)
    data.update(response_status='failed',response_error=response['error'],
                reason='CMA billing credits unavailable; waiting for credit probe',
                credit_wait_since=data.get('credit_wait_since',ledger.tasks.clock()))
    if attempt<=CREDIT_RETRIES:
        command=response_command(data)
        retry={'command_key':'outreach-command-'+row['request_hash']+'-credit-'+str(attempt),
               'source_response_id':data['response_id'],'error':response['error'],'prompt':command['prompt']}
        data.update(credit_retries=attempt,credit_commands=[*data.get('credit_commands',[]),retry])
    else:
        data.update(credit_retry_exhausted=True,reason='CMA credit retry limit reached; billing recovery needs attention')
    row=ledger.tasks.update(row['id'],row['revision'],'credit-wait',data)
    ledger.save(force=True)
    return row


def recover_credit_failures(ledger,cma,gate,*,rows=None):
    """Classify each legacy failure once, before cleanup or any admission."""
    rows=[r for r in (ledger.tasks.all() if rows is None else rows) if r['state']=='failed'
          and r['data'].get('reason')=='Original CMA response ended failed'
          and r['data'].get('agent_id') and r['data'].get('response_id') and not r['data'].get('credit_checked')]
    for row in units(ledger,'credit-recovery',rows):
        data=dict(row['data'])
        try:
            error=data.get('response_error')
            if error is None:error=cma.response(data['response_id']).get('error')
        except Exception as exc:
            ledger.tasks.update(row['id'],row['revision'],'failed',
                {**data,'last_error':'Credit recovery lookup: '+type(exc).__name__+': '+str(exc)[:300]})
            ledger.save();continue  # No cleanup until the original failure is known.
        data.update(response_error=error,credit_checked=True)
        if not credit_failure({'error':error}):
            ledger.tasks.update(row['id'],row['revision'],'failed',data);ledger.save();continue
        gate.observe(row['id'])
        data['credit_recovered']=True
        if data.get('cleanup',{}).get('deleted'):
            # A new lifecycle needs a new key, while the original evidence stays intact.
            restart={k:v for k,v in data.items() if k in
                     {'capacity_retries','transport_retries','credit_retries','previous_operations',
                      'thread_inputs','resolution_retries'} or k.startswith('credit_')}
            restart.update(credit_recovery=data,credit_waiting=True,credit_wait_since=ledger.tasks.clock())
            ledger.tasks.update(row['id'],row['revision'],'queued',restart);ledger.save(force=True)
        else:
            row=ledger.tasks.update(row['id'],row['revision'],'failed',data)
            queue_credit_retry(ledger,row,{'error':error})


def queue_transport_retry(ledger, row, response):
    data=dict(row['data'])
    attempt=data.get('transport_retries',0)+1
    command=response_command(data)
    retry={'command_key':'outreach-command-'+row['request_hash']+'-transport-'+str(attempt),
           'source_response_id':data['response_id'],'error':response['error'],'prompt':command['prompt']}
    data.update(transport_retries=attempt,transport_commands=[*data.get('transport_commands',[]),retry])
    row=ledger.tasks.update(row['id'],row['revision'],'admitting',data)
    ledger.save(force=True)  # Preserve the retry key/prompt, including across ticks.
    return row


def self_contact_ids(config,root):
    account=(config.get('mailbox') or {}).get('account')
    if not account:return frozenset()
    try:
        from .registry import people
        return frozenset(p['id'] for p in people(root) if email(account) in p['emails'])
    except (OSError,ValueError,KeyError):
        return frozenset()


def ingest_reserve(budget):
    """Floor for review/decision/local-result ingest, which runs first.

    Ingest shares the setup lane, which gets only what the stage reserves
    leave. With mail waiting, the delivery backlog reserve raised their sum
    (advance 243 + delivery 180 + mathesis 81 + intake 54 + sent-events 27 +
    automation 15 + owner drafts 10 + review 30 = 640 s) past the 540 s
    budget, and ingest ran 0 units on consecutive ticks on 2026-12-05: signed
    reviews and local results stayed unconsumed while the letters they would
    release waited. A floor gives ingest its own slice from its first unit.
    """
    seconds=float(os.environ.get('OUTREACH_INGEST_RESERVE_SECONDS','60'))
    require(math.isfinite(seconds) and seconds>=0,'Invalid ingest reserve seconds')
    return min(seconds,0.10*budget)


def stage_reserves(budget, *, awaiting_mailbox=False):
    """Per-tick slices kept for stages that otherwise starve.

    Advance: mailbox intake alone took ~300 s on 2026-11-08 and advance never
    reached repairs or queued work. Delivery: it got 0 units for consecutive
    ticks after intake and advance, so reviewed first contacts never left.
    Mathesis (publication loop and Mathesis delivery): on 2026-11-14 it ran
    0 units per tick after pipeline (~140 s) and advance (~310 s), so PASSed
    notes waited many hours for their DOI and Mathesis collection. Sent Items
    has its own slice so delivery cannot consume all of its recording time.
    Inbox intake keeps a dedicated slice when ingest exhausts setup.
    Pipeline reconciliation (new short-note tasks, Mathesis tasks from PASSed
    notes) shared the setup lane after ingest and intake and ran 0 units on
    seven of eight sampled ticks on 2026-11-20; it needs about 20 s.
    """
    env=os.environ.get
    delivery=min(float(env('OUTREACH_DELIVERY_RESERVE_SECONDS','90')),0.15*budget)
    if awaiting_mailbox and 'OUTREACH_DELIVERY_BACKLOG_RESERVE_SECONDS' in os.environ:
        requested=float(env('OUTREACH_DELIVERY_BACKLOG_RESERVE_SECONDS'))
        require(math.isfinite(requested) and requested>=0, 'Invalid delivery backlog reserve seconds')
        delivery=max(delivery,min(requested,budget))
    return {'advance':min(float(env('OUTREACH_ADVANCE_RESERVE_SECONDS','270')),0.45*budget),
            'delivery':delivery,
            'mathesis':min(float(env('OUTREACH_MATHESIS_RESERVE_SECONDS','90')),0.15*budget),
            'sent-events':min(float(env('OUTREACH_SENT_EVENTS_RESERVE_SECONDS','30')),0.05*budget),
            'mailbox-intake':min(float(env('OUTREACH_INTAKE_RESERVE_SECONDS','60')),0.10*budget),
            'pipeline':min(float(env('OUTREACH_PIPELINE_RESERVE_SECONDS','30')),0.05*budget)}


def downstream_order(rows, config, correspondence=()):
    """Finish reviewed-note chains in their existing queued positions.

    Only the chain's positions change hands. In particular, followup is a
    separate line and keeps its place, as do reply and correspondence lanes.
    The stable partition retains each class's existing admission priorities.
    """
    def chain(r):
        return r.get('state') == 'queued' and lane_of(r, config, correspondence) in {
            'firstcontact', 'mathesis', 'shortnote'}
    queued=iter(sorted((r for r in rows if chain(r)),key=lambda r:r['kind']=='shortnote'))
    return [next(queued) if chain(r) else r for r in rows]


def dispatch_order(rows, config=None, correspondence=(), deferred=None):
    """Apply pool turns after all within-group priorities have been resolved."""
    from .sandbox_pool import rotate_groups
    pool = (config or {}).get('sandbox_pool') or {}
    if 'local_kinds' in pool:
        routes = kind_routes(config)
        rows = [row for row in rows if not local_queued(row, routes)]
    ordered = _priority_order(rows, config, correspondence, deferred)
    return rotate_groups(ordered, config or {}, correspondence, deferred or {})


def _priority_order(rows, config, correspondence, deferred):
    # Advance running/finished work first: collecting results and retiring their
    # Sandboxes frees CMA capacity before any queued task tries to start.
    ordered=sorted(rows,key=lambda r:(r['state']=='queued',
                                     0 if r['request']['inputs'].get('automation_parent') else 1,
                                     0 if r['request']['inputs'].get('owner_ids') else 1,
                                     r.get('queue_order',0)))
    config = config or {}
    ordered = interleave(ordered, config, correspondence)
    deferred = deferred or {}
    if correspondence_priority(config):
        ordered.sort(key=lambda r: (
            r['state'] == 'queued',
            r['state'] == 'queued' and lane_of(r, config, correspondence) != 'reply',
            r['state'] == 'queued' and lane_of(r, config, correspondence) != 'correspondence',
            deferred.get(r['id'], len(deferred)) if r['state'] == 'queued' else 0))
    elif deferred:
        ordered.sort(key=lambda r:(r['state']=='queued',
                     deferred.get(r['id'],len(deferred)) if r['state']=='queued' else 0))
    from .engagements import reorder_queued
    return reorder_queued(downstream_order(ordered, config, correspondence), deferred)


def queued_gates(row,tasks,revisions=None):
    """Read-only policy checks shared by admission and kind demand detection."""
    from .pipeline import source_gate
    from .automation import parent_gate, paper_gate, owner_gate
    from .thread_staging import gate as thread_gate
    if row['kind'] == 'mathesis':
        reason = (revisions or note_revisions.Revisions(tasks)).reason(row)
        require(reason is None, reason)
    source_gate(row['request'],tasks,ROOT)
    note_closure.source_gate(row['request'],tasks)
    parents = parent_gate(row['request'],tasks)
    paper_gate(row['request'],ROOT)
    owner_gate(row['request'],ROOT)
    firstcontact_gate(row['request'],ROOT)
    thread_gate(row['request'],ROOT)
    return parents


def recover_uplift(tasks, row, revisions, revision, policy, read_pin, *, dry_run=False):
    """Evaluate a held uplift. Only the coordinator may apply the native plan."""
    from .note_chain import call_native
    request = row['request']
    try:
        parents = queued_gates(row, tasks, revisions)
    except (ValueError, FileNotFoundError):
        return 'refused:queued-gate'
    try:
        binding = request_binding(row['kind'], revision, policy)
    except (ValueError, FileNotFoundError):
        return 'refused:workflow-binding'
    pinned = read_pin(row['kind'], request['source_revision'], request.get('policy_revision'), fetch=False)
    # Rust follows any guard continuations to the actual round. Only the
    # child's event payloads are needed to rule out earlier execution.
    ids = [row['id'], *(parent['id'] for parent in parents)]
    marks = ','.join('?' for _ in ids)
    events = [dict(id=task_id, state=state, revision=rev, data=json.loads(data) if task_id == row['id'] else None)
              for task_id, state, rev, data in tasks.db.execute(
                  f'SELECT id,state,revision,data FROM task_events WHERE id IN ({marks}) ORDER BY seq', ids)]
    def project(task):
        return {key: task[key] for key in ('id', 'kind', 'state', 'revision', 'request', 'data')}

    payload = {'schema': 'outreach.uplift-recovery.v2', 'task': project(row), 'parents': [project(p) for p in parents],
               'events': events, 'attempted': tasks.delivery_attempted(row['id']),
               'current': workflow(row['kind']), 'pinned': pinned, 'binding': binding}
    # The cache can only keep a row held. Always recheck the live Python gates,
    # and never reuse an approval or write anything in an operator inspection.
    key = 'uplift-refusal:' + row['id']
    if not dry_run:
        fingerprint = digest(payload)
        cached = tasks.db.execute("""SELECT json_extract(payload,'$.refused') FROM pipeline_state
                                     WHERE key=? AND json_valid(payload) AND json_extract(payload,'$.hash')=?""",
                                  (key, fingerprint)).fetchone()
        if cached and cached[0] in UPLIFT_REFUSALS:
            return 'refused:' + cached[0]
    plan = call_native(payload, program='outreach-creation-recovery', label='Uplift recovery')
    if isinstance(plan, dict) and set(plan) == {'refused'}:
        require(isinstance(plan['refused'], str) and plan['refused'] in UPLIFT_REFUSALS,
                'Invalid uplift refusal category')
        if not dry_run:
            tasks.db.execute('INSERT OR REPLACE INTO pipeline_state(key,payload) VALUES(?,?)',
                             (key, canonical({'hash': fingerprint, **plan})))
        return 'refused:' + plan['refused']
    require(isinstance(plan, dict) and set(plan) == {'repin', 'reason'} and
            plan['repin'] in (None, WORKFLOW_CHANGED, WORKFLOW_PIN_MISMATCH) and
            isinstance(plan['reason'], str) and plan['reason'], 'Invalid uplift recovery decision')
    if dry_run:
        return 'would-repin' if plan['repin'] else 'would-recover'
    with tasks.tx():
        tasks.db.execute('DELETE FROM pipeline_state WHERE key=?', (key,))
        data = dict(row['data'])
        del data['reason']
        tasks._update(row['id'], row['revision'], 'queued', data, event_reason=plan['reason'])
        if plan['repin']:
            tasks._repin(row['id'], row['revision'] + 1, binding['workflow_hash'], revision,
                         plan['repin'], policy_revision=policy)
    return 'recovered'


def recover_legacy_pins_dry_run(path):
    """Count the complete short-note backlog, independently of the tick budget."""
    from collections import Counter
    from .automation import UPLIFT_HOLD
    counts = {'eligible-queued': 0, 'eligible-held': 0, 'retained': Counter(), 'other-hold-reasons': Counter()}
    reasons = {UPLIFT_HOLD: 'uplift-gate', WORKFLOW_CHANGED: 'workflow-changed',
               WORKFLOW_PIN_MISMATCH: 'workflow-pin-mismatch'}
    path = Path(path).resolve(strict=True)
    require(not any(path.with_name(path.name + suffix).exists() for suffix in ('-wal', '-journal')),
            'Expected a standalone ledger snapshot')
    with closing(Tasks(path, read_only=True)) as tasks:
        tasks.db.execute('BEGIN')
        for (task_id,) in tasks.db.execute(
                "SELECT id FROM tasks WHERE kind='shortnote' AND state IN ('queued','credit-wait','held')"):
            row = tasks.get(task_id)
            outcome = ('split-binding' if 'policy_revision' in row['request']
                       else tasks.legacy_source_pin_status(row))
            if outcome in ('eligible-queued', 'eligible-held'):
                counts[outcome] += 1
            else:
                counts['retained'][outcome] += 1
                if outcome == 'other-hold':
                    data = row['data']
                    reason = data.get('reason')
                    label = reasons.get(reason) if isinstance(reason, str) else None
                    if not label:
                        result = data.get('result')
                        label = ('agent-hold' if isinstance(result, dict) and result.get('outcome') == 'hold'
                                 else 'other-reason' if reason else 'no-reason')
                    counts['other-hold-reasons'][label] += 1
    return counts


def recover_uplifts_dry_run(path):
    """Count all exact gate holds on a standalone copy, without tick limits or effects."""
    from collections import Counter
    from .automation import UPLIFT_HOLD

    @cache
    def read_pin(kind, source, policy, *, fetch):
        require(not fetch, 'Dry run cannot fetch workflow revisions')
        try:
            return request_binding(kind, source, policy)['workflow_hash']
        except (ValueError, FileNotFoundError):
            return None

    counts = Counter({'would-recover': 0, 'would-repin': 0})
    with closing(Tasks(path, read_only=True)) as tasks:
        revision, policy = source_head(ENGINE_ROOT), current_policy_revision()
        for (task_id,) in tasks.db.execute(
                """SELECT id FROM tasks WHERE state='held' AND kind='shortnote'
                   AND json_extract(data,'$.reason')=?""", (UPLIFT_HOLD,)):
            outcome = recover_uplift(tasks, tasks.get(task_id), None, revision, policy, read_pin, dry_run=True)
            counts[outcome] += 1
    return counts


def mailbox_retry_data(data, label, key, exc, now):
    transient = (exc.code in TRANSIENT_HTTP or 500 <= exc.code < 600) if isinstance(exc, HTTPError) else (
        isinstance(exc, (URLError, TimeoutError, ConnectionError)))
    diagnostic = type(exc).__name__ + ': ' + str(exc)[:300]
    if not transient:
        mailbox_retry_succeeded(data, key)
        return 'held', {**data, 'reason': label + ' failed: ' + diagnostic}
    retries = data.get(key, 0)
    if retries >= RESOLUTION_RETRIES:
        return 'held', {**data, 'reason': label + ' retry budget exhausted: ' + diagnostic,
                        'mailbox_retry': {'status': 'exhausted', 'phase': key, 'attempts': retries + 1,
                                          'since': now}}
    return 'queued', {**data, key: retries + 1, 'last_error': label + ' retry: ' + diagnostic,
                      'mailbox_retry': {'status': 'scheduled', 'phase': key,
                                        'next_at': now + min(1800, 60 * 2**retries)}}


def legacy_mailbox_hold(row):
    if (row['kind'] not in CORRESPONDENCE_KINDS or row['state'] != 'held'
            or not unstarted(row) or row['data'].get('mailbox_retry')):
        return None
    reason = row['data'].get('reason', '')
    match = re.match(r'^(Thread resolution|Reply mailbox history) failed: '
                     r'(?:HTTPError: HTTP Error (\d{3})\b|(?:URLError|TimeoutError|Connection(?:Reset|Aborted|Refused)?Error):)',
                     reason)
    if match and (not match[2] or 500 <= int(match[2]) < 600 or int(match[2]) in TRANSIENT_HTTP):
        return 'resolution_retries' if match[1] == 'Thread resolution' else 'mailbox_history_retries'
    return None


def legacy_thread_hold(row):
    return (row['data'].get('reason') == LEGACY_RESOLUTION_REASON and unstarted(row)
            and bool(row['request']['inputs'].get('thread_ref')))


def mailbox_retry_waiting(row, now):
    retry = row['data'].get('mailbox_retry') or {}
    return row['kind'] in CORRESPONDENCE_KINDS and retry.get('status') == 'scheduled' and now < retry['next_at']


def mailbox_retry_succeeded(data, key):
    data.pop(key, None)
    if data.get('mailbox_retry', {}).get('phase') == key:
        data.pop('mailbox_retry')


def lane_demand(row,tasks,config,active,ignore,revisions=None):
    """Held, disabled, delayed or policy/owner-blocked work reserves no share.

    This uses local evidence only; mailbox hydration still runs at admission.
    The caller scopes competing demand to lanes that share Sandbox slots.
    """
    if row['state']!='queued' or not config['kinds'].get(row['kind'],False):return False
    pool = config.get('sandbox_pool') or {}
    if 'local_kinds' in pool and local_queued(row, kind_routes(config)):return False
    if mailbox_retry_waiting(row,tasks.clock()):return False
    recovery=row['data'].get('recovery',{})
    if recovery.get('status')=='lookup-pending':return False
    if recovery.get('status')=='retry-scheduled' and tasks.clock()<recovery['next_at']:return False
    # Unstarted demand can bind the current workflow when its slot opens.
    if not unstarted(row) and not matches_workflow(row,workflow(row['kind'])):return False
    if any(owners(r,ignore)&owners(row,ignore) for r in active):return False
    try:queued_gates(row,tasks,revisions)
    except ValueError:return False
    return True


def malformed_result(row):
    return (row['state']=='held' and 'result' not in row['data']
            and row['data'].get('reason','').startswith(RESULT_REPAIR_REASON))


def queue_result_repair(ledger,row,config,ignore=frozenset()):
    """Checkpoint one correction turn on the original Agent before admission."""
    data=dict(row['data'])
    if (not malformed_result(row) or config['paused'] or not config['kinds'].get(row['kind'],False)
            or not data.get('agent_id') or not data.get('response_id') or data.get('cleanup',{}).get('deleted')
            or data.get('repair_attempts',0)>=RESULT_REPAIR_LIMIT):
        return row
    active=[r for r in ledger.tasks.all() if r['state'] in ACTIVE]
    if len(active)>=config['max_active'] or any(owners(r,ignore)&owners(row,ignore) for r in active):
        return row
    attempt=data.get('repair_attempts',0)+1
    error=data.get('repair_error')
    if error is None:
        # Old holds predate specific contract errors; diagnose their saved bytes
        # before asking the original Agent to correct them.
        try:validate_result(json.loads(data.get('response_text','')),row)
        except (ValueError,KeyError,TypeError) as exc:error=str(exc)
        if error is None:error=data['reason'][len(RESULT_REPAIR_REASON):]
    repair={'command_key':'outreach-repair-'+row['request_hash']+'-'+str(attempt),
            'source_response_id':data['response_id'], 'response_text':data.get('response_text',''),
            'error':error,
            'prompt':('Correct the final result for the same Outreach task '+row['id']+'.\n'
                      'Return only the corrected final JSON object for the same task. Do not redo the research. '
                      'Keep artifacts unchanged unless the error concerns them. All original task and policy gates still apply.\n'
                      'Exact validation error:\n'+error)}
    data.update(repair_attempts=attempt,repairs=[*data.get('repairs',[]),repair])
    row=ledger.tasks.update(row['id'],row['revision'],'admitting',data)
    ledger.save(force=True)  # Corrections replay this exact command, never a new turn.
    return row


def _local_turns(keys, letters, after, letter_after):
    """Reference order for validating and recovering invalid native local-checks results."""
    priority = sorted((i for i in range(len(keys)) if letters[i]),
                      key=lambda i: (keys[i] <= letter_after, keys[i]))
    rotation = sorted((i for i in range(len(keys)) if not letters[i]),
                      key=lambda i: (keys[i] <= after, keys[i]))
    priority = priority[:LOCAL_CHECK_LIMIT // 2 if rotation else LOCAL_CHECK_LIMIT]
    rotation = rotation[:LOCAL_CHECK_LIMIT - len(priority)]
    return [i for pair in zip_longest(priority, rotation) for i in pair if i is not None]


def advance(ledger,cma,config,folder,revision=None,mailbox=None,oracle_capacity=ORACLE_CAPACITY_UNSET,
            *, reply_budget=None):
    validate_lanes(config)
    from .sandbox_pool import POOL_WAIT_SECONDS, SandboxPool, admission_reserve, rotate_groups
    from .pipeline import source_gate
    from .automation import UPLIFT_HOLD, approved_route, mail_routing_override, parent_gate, owner_gate
    from .automation import paper_gate
    tasks=ledger.tasks;updates=[]
    suffixes=home_domains(config)
    tick=getattr(ledger,'tick',None)
    advance_clock=tick.clock if tick else ledger.clock
    advance_started=advance_clock()
    last_artifact_save=advance_started
    # An absent section preserves the legacy queue and unlimited cleanup share.
    from .location import validate_advance
    retire_fraction=validate_advance(config)
    retire_limit=max(0,tick.limit()-advance_started)*retire_fraction if tick and retire_fraction is not None else None
    retire_elapsed=0.0
    unit_seconds=None
    if tick:
        unit_seconds=float(os.environ.get('OUTREACH_RESULT_UNIT_BUDGET_SECONDS','240'))
        require(math.isfinite(unit_seconds) and unit_seconds>0,'Invalid result unit budget seconds')
    if oracle_capacity is ORACLE_CAPACITY_UNSET:oracle_capacity=oracle_capacity_snapshot(tasks)
    history_tick_started=False
    snapshot={'version':None,'rows':None}
    def current_rows():
        # Reuse read-only rows inside this serialized stage. Task writes (even
        # raw SQL/other connections) invalidate; pool/tick bookkeeping does not.
        version=tasks.row_version()
        if snapshot['version']!=version:
            snapshot.update(version=version,rows=tasks.all())
        return snapshot['rows']
    from .independent_review import enabled as hosted_review_enabled
    from .location import paper_held_history_freshness, paper_held_mode
    from .paper_held import MODE_HOLD, convert, mode_hold, resume_queued
    from . import firstcontact_history
    thread_reply = paper_held_mode(config) == 'thread-reply'
    history_freshness = paper_held_history_freshness(config)
    # Check held recipient plans before a mode change returns them to the queue.
    updates.extend(convert(ledger, config, ROOT, revision, reply_budget=reply_budget))
    resume_queued(ledger, config)
    initial_rows = current_rows()
    local_tables = {} if (config.get('sandbox_pool') or {}).get('local_kinds') else None
    with gate_reads(local_tables):
        # A legacy contact for the mailbox itself must not serialize all owners.
        mailbox_self=self_contact_ids(config,ROOT)
        correspondence = linked_contacts(initial_rows, ROOT, config)
    pool=SandboxPool(ledger,config['sandbox_pool'],config['kinds'],
                     correspondence=correspondence,rows=initial_rows,
                     reserve_review_slots=int(bool(hosted_review_enabled(config)))) if config.get('sandbox_pool') else None
    grouped=bool(pool and config['sandbox_pool'].get('groups'))
    routes = pool.kind_groups if pool and 'local_kinds' in config['sandbox_pool'] else {}
    revisions = note_revisions.Revisions(tasks, initial_rows) if config['kinds'].get('mathesis') else None
    multiple_groups=grouped and len(config['sandbox_pool']['groups'])>1
    reserve_seconds=admission_reserve(config.get('sandbox_pool') or {})
    failure_pool=pool or SandboxPool(ledger,{'max_sandboxes':1,'agents_per_sandbox':1},rows=initial_rows)
    credit=CreditGate(ledger,config)
    def reconcile_local_probe():
        if not routes or not credit.block or not credit.block.get('probe_task'):return
        probe = next((r for r in current_rows() if r['id'] == credit.block['probe_task']), None)
        if probe and local_kind(probe['kind'], routes) and probe['state'] not in ACTIVE:
            # Local routing needs handle presence and the truth of execution_restart.
            task = {k: probe[k] for k in ('id', 'state', 'kind')}
            task['data'] = {k: bool(v) for k, v in probe['data'].items()}
            released = sandbox_lifecycle.native('local-probe', block=credit.block, task=task,
                config={'sandbox_pool': {'local_kinds': config['sandbox_pool']['local_kinds']}})
            if released is not None:
                credit.block = released
                credit.save()
    reconcile_local_probe()
    def admission_groups():
        # Reuse health's verified availability and the ordinary live-reference
        # and review-reservation counts. This performs no provider I/O and does
        # not claim a slot or bypass any later admission gate.
        if retire_fraction is None or not pool or config['paused']:return set()
        current=current_rows()
        active=[r for r in current if r['state'] in ACTIVE]
        if len(active)>=config['max_active']:return set()
        busy=set().union(*(owners(r,mailbox_self) for r in active))
        groups=set();checked=set()
        for row in current:
            if row['state']!='queued' or not config['kinds'].get(row['kind'],False):continue
            if local_queued(row, routes):continue
            if busy&owners(row,mailbox_self) or mailbox_retry_waiting(row,tasks.clock()):continue
            recovery=row['data'].get('recovery',{})
            if (recovery.get('status')=='lookup-pending' or
                    (recovery.get('scope')=='observation' and recovery.get('status')=='needs-operator') or
                    (recovery.get('status')=='retry-scheduled' and tasks.clock()<recovery['next_at'])):continue
            if not credit.allow(row,reserve=False):continue
            group=pool.group(row)
            if group in checked:continue
            checked.add(group)
            if pool.can_admit(row,current):groups.add(group)
        return groups
    def retirement_ready():
        # Share-only skips keep their ordinary tier next tick. The row still
        # owns its cleanup handles; tick exhaustion records its own deferrals.
        return retire_limit is None or retire_elapsed<retire_limit or not admission_groups()
    @contextmanager
    def retirement_time():
        nonlocal retire_elapsed
        if retire_limit is None:
            yield;return
        started=advance_clock()
        try:yield
        finally:retire_elapsed+=max(0,advance_clock()-started)
    with phase(ledger,'credit-recovery'):recover_credit_failures(ledger,cma,credit,rows=current_rows())
    with phase(ledger,'execution-recovery'):recover_execution_failures(ledger,cma,config,rows=current_rows())
    with phase(ledger,'pool-health'):
        if failure_pool:failure_pool.health(cma,rows=current_rows())
    # Health is nested inside advance. Its last checkpoint can move the
    # job cutoff before the next named phase (approved) is even reached.
    if tick:tick.check_work()
    retire_entries=getattr(failure_pool,'entries',None)
    retire_failed=getattr(failure_pool,'failed',None)
    retire_entries=retire_entries if isinstance(retire_entries,list) else []
    retire_failed=retire_failed if isinstance(retire_failed,list) else []
    # Healthy pools need no lifecycle policy call (including fixed-count
    # operation when the optional memory-admission native binary is absent).
    retire_candidates=[e for e in retire_entries if e.get('state')=='failed' or
                       e.get('stalled') or e.get('lifecycle_stall')]
    retire_sandboxes=set(sandbox_lifecycle.native('retire-sandboxes',
        entries=retire_candidates,failed=retire_failed)) if retire_candidates or retire_failed else set()
    deferred_sandboxes={}
    def retire_sandbox(data):
        return next((data[key] for key in ('pool_sandbox_id','sandbox_id','owned_sandbox_id')
                     if data.get(key) in retire_sandboxes),None)
    def retire_deferred(task_id,sandbox_id,retry_at):
        if tick:
            pending=tick.pending.setdefault('advance',[])
            if task_id not in pending:pending.append(task_id)
            tick.retire_deferred.add(task_id)
        retry_iso=datetime.fromtimestamp(retry_at,timezone.utc).isoformat()
        print(f'retire-deferred task={diagnostic_id(task_id)} sandbox={diagnostic_id(sandbox_id)} retry_at={retry_iso}',
              file=sys.stderr,flush=True)
    # Limit fresh Sandbox creates after capacity failures in the same group.
    capacity_limited=set()
    # A repinned Agent hold still owns its original cleanup handles.
    stage_rows = current_rows()
    from . import source_notes
    from collections import Counter
    skips=Counter()  # content-free admission decisions, logged once per tick
    resumable_holds, newer_holds = set(), {}

    def hold_plan_failed():
        # Don't pay for another timeout on every remaining hold in this pass.
        resumable_holds.clear()
        newer_holds.clear()
        skips['workflow-plan-unavailable'] += 1

    if not config['paused']:
        try:
            resumable_holds, newer_holds = source_notes.workflow_holds(tasks.db, stage_rows)
        except source_notes.PLANNER_ERRORS:
            hold_plan_failed()

    current_policy = current_policy_revision()
    legacy_counts = Counter()
    def legacy_staging(row):
        result = row['data'].get('result')
        report = result.get('report') if isinstance(result, dict) else None
        if (not current_policy or row['kind'] != 'shortnote' or row['state'] != 'held'
                or 'policy_revision' in row['request'] or not isinstance(report, str)):
            return False
        if report == LEGACY_STAGING_REPORT:
            return True
        prefix = LEGACY_STAGING_REPORT + '.'
        if row['data'].get('executor') != 'local-codex' or not report.startswith(prefix):
            return False
        # Rust char::is_whitespace excludes the four extra Python C0 separators.
        rest = report[len(prefix):]
        return not rest or (rest[0].isspace() and rest[0] not in '\x1c\x1d\x1e\x1f')

    def local_hold(row):
        return row['state']=='held' and (unstarted(row) or policy_mismatch_hold(row) or source_staging_hold(row)
                                        or legacy_staging(row))

    def advance_needed(row):
        if local_queued(row, routes):return False
        # Retained execution handles are evidence, not recurring CMA work. Keep
        # local hold/repin checks and unfinished owned-Sandbox retirement.
        if row['state'] in ACTIVE|{'queued','approved'} or local_hold(row):
            return True
        data=row['data'];cleanup=data.get('cleanup') or {}
        owned=pool.owned_sandbox(data) if pool else data.get('owned_sandbox_id')
        if data.get('pool_sandbox_id'):owned=None
        return not cleanup.get('deleted') or bool(owned and not cleanup.get('sandbox_retired'))
    rows=[r for r in stage_rows if (r['state']!='superseded' or
          r['data'].get('reason') in (WORKFLOW_PIN_MISMATCH, LEGACY_SOURCE_PIN)) and
          (r['state'] in ACTIVE|{'queued','approved'} or r['data'].get('agent_id') or
           r['data'].get('operation_id') or local_hold(r))
          and advance_needed(r)]
    fetch_revision = getattr(ledger.releases, 'fetch_workflow_revision', None)
    fetched_revisions = set()
    pin_checks = {}
    held_repins = local_repins = uplift_recoveries = 0
    waiting_repin = set()
    # Share each local kind's current hash across this tick's checks and queue summary.
    local_workflow = cache(workflow)

    @cache
    def split_binding():
        nonlocal revision
        try:
            revision = revision or source_head(ENGINE_ROOT)
            binding = request_binding('shortnote', revision, current_policy)
            if binding == dict(source_revision=revision, policy_revision=current_policy,
                               workflow_hash=local_workflow('shortnote')):
                return binding
        except (ValueError, FileNotFoundError):
            pass
        return None

    def read_pinned_workflow(kind, source, policy=None, *, fetch=True):
        key = (kind, source, policy, fetch)
        if key not in pin_checks:
            try:
                pin_checks[key] = request_binding(kind, source, policy)['workflow_hash']
            except (ValueError, FileNotFoundError):
                pin_checks[key] = None
                if not fetch:
                    return None
                pins = ((source, True), (policy, False)) if policy else ((source, False),)
                for commit, engine in pins:
                    pin = (commit, engine)
                    if not fetch_revision or pin in fetched_revisions or len(fetched_revisions) >= WORKFLOW_REPIN_LIMIT:
                        continue
                    fetched_revisions.add(pin)
                    with unit(ledger, 'advance', commit, 'workflow-source') as ready:
                        if ready:
                            if engine:
                                fetch_revision(commit, engine=True)
                            else:
                                fetch_revision(commit)
                try:
                    pin_checks[key] = request_binding(kind, source, policy)['workflow_hash']
                except (ValueError, FileNotFoundError):
                    pass
        return pin_checks[key]

    collections=[];collecting=set();retirement_groups=set()
    defer_collections=any(r['state']=='queued' for r in rows)
    def advance_order():
        # Observe live work and capacity/credit failures first. Completed
        # responses are checkpointed here; their expensive file collection
        # follows an admission pass, using the ordinary owner/lane/pool gates.
        # Deferred queued work keeps its priority within each admission pass.
        # Refresh rows routed in the cheap approved pass so their ordinary
        # cleanup can still run, budget permitting. Do not retry routing errors.
        tick=getattr(ledger,'tick',None)
        priority={key:i for i,key in enumerate(tick.previous.get('advance',[]))} if tick else {}
        from .engagements import annotate, reorder_queued
        ordered=_priority_order(annotate([tasks.get(r['id']) if r['state']=='approved' else r for r in rows], ROOT, tasks.clock()),
                               config, correspondence, priority)
        ordered=[r for r in ordered if r['state']!='approved' and advance_needed(r)]
        deferred=set()
        work=ordered+history_rows
        prioritize_queued = correspondence_priority(config)
        if tick:
            work=sorted(work,key=lambda r:priority.get(r['id'],len(priority)))
            deferred=set(priority)
        if not prioritize_queued:
            # Saved queue positions still get their earlier turn, but the chain
            # fills them downstream-first. Keep this local scheduling membership
            # separate from the tick's original durable deferral handles.
            reordered=downstream_order(work, config, correspondence)
            deferred={new['id'] for old,new in zip(work,reordered) if old['id'] in deferred}
            work=reordered
            ordered=[r for r in work if 'history_task' not in r]
        work = reorder_queued(work, priority)
        ordered = reorder_queued(ordered, priority)
        # Deferred queued rows take their turns in the same group rotation.
        ordered = rotate_groups(ordered, config, correspondence, priority)
        prioritize_queued = prioritize_queued or multiple_groups
        # 1) observe live CMA work/recover failures, 2) admit queued work,
        # 3) collect completed results and retry newly available capacity,
        # 4) cleanup-only rows. Slot-releasing stops still precede admissions;
        # deletion confirmations stay at the end. With the retirement share
        # enabled, spare group capacity lets admissions precede cleanup.
        def first(r):
            # Live work, failed provisioning and legacy staging holds get a
            # turn before new admissions can spend the source-pin budget.
            return r['state']!='queued' and (r['state'] in ACTIVE or legacy_staging(r) or
                (r['state']=='failed' and not r['data'].get('agent_id')))
        def holds_slot(r):
            # Finished work whose Agent stop is not yet accepted still reserves a
            # pool slot. Retirement is one or two requests, so free those slots
            # before admissions; deletion confirmations stay at the end.
            cleanup=r['data'].get('cleanup') or {}
            return (r['state']!='queued' and not first(r) and bool(r['data'].get('agent_id'))
                    and not (cleanup.get('deleted') or cleanup.get('stopped') or
                             cleanup.get('status') in {'stopping','stopped','deleting','deleted'}))
        # Rows on a pool Sandbox CMA reports outside HEALTHY (credential_rotating
        # for hours on 2026-11-08) only make slow, failing calls; they wait
        # behind admissions so a healthy Sandbox does not sit empty.
        from .sandbox_pool import HEALTHY
        entries=getattr(failure_pool,'entries',None)
        unhealthy={e['sandbox_id'] for e in (entries if isinstance(entries,list) else [])
                   if e.get('state') not in HEALTHY}
        def stalled(r):
            d=r['data']
            return r['state']!='queued' and bool(unhealthy) and (
                d.get('sandbox_id') in unhealthy or d.get('pool_sandbox_id') in unhealthy)
        def cleanup_only(r):
            d=r['data']
            exhausted=malformed_result(r) and d.get('repair_attempts',0)>=RESULT_REPAIR_LIMIT
            needs_agent=(r['state']!='failed' and d.get('agent_id') and d.get('response_id') and
                         'result' not in d and not exhausted)
            return not needs_agent
        def saved_collection(r):
            saved=r.get('data',{}).get('completed_response') or {}
            return bool(saved and saved.get('response_id')==r['data'].get('response_id'))
        # Free capacity must get a turn before saved bookkeeping/cleanup. Saved
        # observations, collection and work needing its Agent retain first place.
        # Without verified free groups the saved order is exactly the legacy one.
        admit_before_deferred=bool(admission_groups())
        postponed=[]
        for r in work:
            if r['id'] not in deferred:continue
            if prioritize_queued and r.get('state') == 'queued':continue
            if (admit_before_deferred and ('history_task' in r or not
                    (first(r) or saved_collection(r) or (holds_slot(r) and not cleanup_only(r))))):
                postponed.append(r)
                continue
            # A saved completion already had its admission pass on an earlier
            # tick; collect it now rather than putting it behind that pass again.
            if saved_collection(r):
                collecting.add(r['id'])
            yield r
        ordered_live=[r for r in ordered if not stalled(r)]
        queued=[r for r in ordered_live if r['state']=='queued']
        ordered_live=[r for r in ordered_live if r['id'] not in deferred]
        yield from [r for r in ordered_live if first(r)]
        free_groups=admission_groups()
        def admission_first(r):
            return bool(pool and pool.group(r) in free_groups)
        postponed_queued={r['id'] for r in postponed if r.get('state')=='queued'}
        admissions=[r for r in queued if prioritize_queued or r['id'] not in deferred or
                    (r['id'] in postponed_queued and admission_first(r))]
        if free_groups:
            # A full or unrelated group must not hide verified free capacity.
            # Work that still needs its Agent retains its earlier turn.
            yield from [r for r in ordered_live if holds_slot(r) and not cleanup_only(r)]
            free_retirements=[r for r in ordered_live if holds_slot(r) and cleanup_only(r) and admission_first(r)]
            saved_retirements=[r for r in postponed if 'history_task' not in r and
                               holds_slot(r) and cleanup_only(r) and admission_first(r)]
            retirement_groups.update(pool.sandbox_group(r) for r in free_retirements+saved_retirements)
            yield from [r for r in admissions if admission_first(r)]
            for r in postponed:
                if r['id'] in postponed_queued and admission_first(r):continue
                yield r
                if r in saved_retirements:
                    # Fill a released slot before the next retirement decides
                    # whether free queued work still needs its budget share.
                    yield from [q for q in admissions if pool.group(q)==pool.group(r) and
                                tasks.get(q['id'])['state']=='queued']
            yield from [r for r in ordered_live if holds_slot(r) and cleanup_only(r) and not admission_first(r)]
            yield from [r for r in admissions if not admission_first(r)]
        else:
            yield from postponed
            yield from [r for r in ordered_live if holds_slot(r)]
            yield from admissions
        # Response handles/text are already durable. No second CMA response
        # read is needed, and a free/new Sandbox has had an admission chance.
        # The collection window starts here: with ~190 queued rows the admission
        # pass alone outlasted a window counted from the stage start, so every
        # completed result was deferred on each tick while its Agent kept a
        # pool slot (2026-11-12..13: all six slots of the only healthy Sandbox).
        if collections:result_window['start']=advance_clock()
        for r in collections:
            collecting.add(r['id'])
            yield r
        # Collection/stop may have released capacity that was full above.
        # Retry only still-queued rows, never an admitted task's command.
        if collections:
            yield from [r for r in queued if tasks.get(r['id'])['state']=='queued']
        if free_groups:
            yield from free_retirements
            retirement_groups.clear()
            # Reuse capacity released in these groups before considering a new
            # Sandbox. Recheck state so an admitted command is never replayed.
            yield from [r for r in admissions if admission_first(r) and tasks.get(r['id'])['state']=='queued']
        yield from [r for r in ordered_live if r['state']!='queued' and not first(r) and not holds_slot(r)]
        yield from [r for r in ordered if stalled(r) and r['id'] not in deferred]
        yield from [r for r in history_rows if r['id'] not in deferred]
    # Completed-result collection (artifact readback and preservation) can take
    # 20-200 s per task. Count recovery/health time too and check BEFORE polling
    # a response or beginning collection, rather than after the response read.
    # Collection also checks the tick and per-result deadlines between files.
    result_window={'start':advance_started,'limit':float(os.environ.get('OUTREACH_RESULT_BUDGET_SECONDS','120'))}
    def result_ready(row):
        ready=(advance_clock()-result_window['start']<result_window['limit'] and
               recheck.due(tasks,'result',row['id'],row['data'].get('response_id')))
        if not ready and tick:
            pending=tick.pending.setdefault('advance',[])
            if row['id'] not in pending:pending.append(row['id'])
        return ready
    def short_on_time(row):
        if not tick or tick.limit()-tick.clock() >= reserve_seconds:
            return False
        skips['budget-reserve']+=1
        recording.admission(row['id'],'budget-reserve',False)
        pending=tick.pending.setdefault('advance',[])
        if row['id'] not in pending:pending.append(row['id'])
        return True
    def active_count():
        marks=','.join('?'*len(ACTIVE))
        return tasks.db.execute('SELECT COUNT(*) FROM tasks WHERE state IN ('+marks+')',tuple(ACTIVE)).fetchone()[0]
    # Historical Agent cleanup joins the same fair work queue. Keeping a
    # separate trailing pass left it permanently behind live work as well.
    history_rows=[];history_retired=0
    def history_error(key,exc):
        if hasattr(ledger,'connector_errors'):
            ledger.connector_errors.append({'connector':'history-retire','task_id':key,
                                            'error':type(exc).__name__+': '+str(exc)[:300]})
        else:
            print('history-retire',key[:128],type(exc).__name__[:80],file=sys.stderr)
    def historical_agent(data,entry):
        agent=entry.get('agent_id')
        return (isinstance(agent,str) and agent and agent!=data.get('agent_id') and
                not (entry.get('cleanup') or {}).get('deleted') and entry.get('cleanup_errors',0)<3)
    for row in stage_rows:
        if row['state'] in ACTIVE:continue
        data=row['data']
        history=data.get('execution_history',[])
        if not isinstance(history,list):
            history_error(row['id'],TypeError('Invalid execution history'))
            continue
        for index,entry in enumerate(history):
            key=row['id']+'-history-'+str(index)
            try:
                if not historical_agent(data,entry):continue
            except Exception as exc:
                history_error(key,exc)
                continue
            history_rows.append({'id':key,
                                 'history_task':row['id'],'history_agent':entry['agent_id'],
                                 'history_key':'outreach-retire-history-'+row['request_hash']+'-'+str(index)})
    def local_rows():
        candidates = [r for r in stage_rows if local_queued(r, routes)
                      and config['kinds'].get(r['kind'])] if routes else []
        cursors = ('local_admission_cursor', 'local_letter_cursor')
        saved = dict(tasks.db.execute('SELECT key,payload FROM pipeline_state WHERE key IN (?,?)', cursors))
        if not candidates:
            if saved:tasks.db.execute('DELETE FROM pipeline_state WHERE key IN (?,?)', cursors)
            return
        # Use inherited queue positions so a repin cannot jump the rotation.
        keys = [r['queue_order'] for r in candidates]
        kinds = [r['kind'] for r in candidates]
        letters = [kind in LOCAL_LETTER_KINDS for kind in kinds]
        after, letter_after = (json.loads(saved.get(cursor, '0')) for cursor in cursors)
        turns = sandbox_lifecycle.native('local-checks', keys=keys, kinds=kinds,
                                         after=after, letter_after=letter_after)
        expected = _local_turns(keys, letters, after, letter_after)
        if turns != expected or any(type(i) is not int for i in turns):
            print('Invalid native local-checks indices. Expected interleaved queue positions. '
                  'Falling back to Python checks.', file=sys.stderr, flush=True)
            turns = expected
        visited = 0
        for index in turns:
            if tick and tick.limit()-tick.clock() < reserve_seconds:break
            yield candidates[index]
            visited += 1
        for letter, cursor in zip((False, True), cursors):
            positions = [keys[i] for i in turns[:visited] if letters[i] == letter]
            if not positions:
                continue
            if len(positions) < letters.count(letter):
                tasks.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',
                                 (cursor, canonical(positions[-1])))
            elif cursor in saved:
                tasks.db.execute('DELETE FROM pipeline_state WHERE key=?', (cursor,))

    def advance_rows():
        # Local policy checks and one state update must not wait for CMA reads,
        # artifact collection or retirement, even if an earlier phase overran.
        with phase(ledger,'approved'):
            yield from [r for r in rows if r['state']=='approved']
            blocked = [r for r in stage_rows if r['kind']=='reply' and r['state']=='held'
                       and r['data'].get('owner_question_blockers')]
            if blocked:
                open_ids = {task_id for task_id, _, _ in tasks.owner_questions()}
                yield from ({**r, 'retry_no_reply': True} for r in blocked
                            if open_ids.isdisjoint(r['data']['owner_question_blockers']))
        # Carry answers from resumable holds before the queued successor can be admitted.
        if not config['paused']:
            for original in stage_rows:
                kind = original['kind']
                if (original['state'] != 'held' or kind not in CORRESPONDENCE_KINDS
                        or not config['kinds'].get(kind) or not answer_continuation(original)):
                    continue
                row = tasks.get(original['id'])
                if row['state'] == 'held' and (legacy_mailbox_hold(row) or legacy_thread_hold(row)
                        or (unstarted(row) and row['data'].get('reason') == WORKFLOW_CHANGED
                            and not mailbox_retry_waiting(row, tasks.clock()))):
                    supersede_if_covered(row)
            # Local ledger checks never consume CMA units or deferral slots.
            yield from local_rows()
        yield from units(ledger,'advance',advance_order(),timed=False,preserve_order=True)
    def supersede_if_covered(row, *, answers_only=False):
        candidates = current_rows()
        successor = later_inbound_task(row, candidates, answers_only=answers_only)
        reason = 'A later task covers the same incoming message'
        if not successor and row['state'] == 'held':
            successor = newer_conversation_task(row, candidates)
            reason = 'Another task covers a newer incoming message in the same conversation'
        if not successor:
            return False
        tasks.supersede_inbound(row, successor, reason)
        ledger.save()
        updates.append(row['id'])
        return True

    def retire_history(original):
        nonlocal history_retired
        try:
            if history_retired>=RETIRE_HISTORY_PER_TICK:
                if tick:tick.pending.setdefault('advance',[]).append(original['id'])
                return
            row=tasks.get(original['history_task']);data=dict(row['data'])
            if row['state'] in ACTIVE:return
            # Local workflow repinning can replace the staged task's data.
            history=list(data.get('execution_history',[]))
            index=next((i for i,item in enumerate(history)
                        if isinstance(item,dict) and item.get('agent_id')==original['history_agent']),None)
            if index is None or not historical_agent(data,history[index]) or not retirement_ready():return
            entry=dict(history[index])
            retry_sandbox=retire_sandbox(entry)
            cleanup=entry.get('cleanup') or {}
            # A row that is not due keeps its revision: no bookkeeping write.
            if retry_sandbox and tasks.clock()<cleanup.get('next_at',0):return
            if retry_sandbox in deferred_sandboxes:
                retry_at=max(cleanup.get('next_at',0),deferred_sandboxes[retry_sandbox])
                entry['cleanup']={**cleanup,'next_at':retry_at}
                history[index]=entry;data['execution_history']=history
                tasks.update(row['id'],row['revision'],row['state'],data);ledger.save()
                retire_deferred(original['id'],retry_sandbox,retry_at)
                return
            history_retired+=1
            with retirement_time():
                key=original['history_key']
                if isinstance(getattr(ledger,'_cma_journal',None),cma_journal.Journal):
                    try:cma_journal.checkpoint(ledger,'history-retire',key,row)
                    except Exception as exc:
                        # No CMA attempt occurred. Leave the entry due for the next tick.
                        history_error(original['id'],exc)
                        if tick:tick.pending.setdefault('advance',[]).append(original['id'])
                        return
                inputs_bundle.delete_bundle(cma,entry,task=row['id'],tick=tick)
                retire_started=advance_clock();retire_timed_out=False
                try:
                    entry['cleanup']=cma.retire(entry['agent_id'],key,None,
                        previous=entry.get('cleanup'),now=tasks.clock())
                    if cleanup.get('retire_backoff_seconds'):
                        entry['cleanup']['retire_backoff_seconds']=cleanup['retire_backoff_seconds']
                    entry.pop('cleanup_error',None)
                except Exception as exc:
                    entry['cleanup_error']=type(exc).__name__+': '+str(exc)[:300]
                    retire_timed_out=isinstance(exc,(TimeoutError,ConnectionError))
                    if not (retry_sandbox and (retire_timed_out or advance_clock()-retire_started>=recheck.SLOW_SECONDS)):
                        entry['cleanup_errors']=entry.get('cleanup_errors',0)+1
                if retry_sandbox and (retire_timed_out or advance_clock()-retire_started>=recheck.SLOW_SECONDS):
                    entry['cleanup']=sandbox_lifecycle.native('retire-backoff',
                        cleanup=entry.get('cleanup') or {},now=tasks.clock())
                    deferred_sandboxes[retry_sandbox]=entry['cleanup']['next_at']
                    retire_deferred(original['id'],retry_sandbox,entry['cleanup']['next_at'])
            history[index]=entry;data['execution_history']=history
            tasks.update(row['id'],row['revision'],row['state'],data);ledger.save()
        except Exception as exc:
            history_error(original['id'],exc)

    for original in advance_rows():
        if 'history_task' in original:
            retire_history(original)
            continue
        row=tasks.get(original['id']);data=dict(row['data'])
        if row['state']=='superseded' and data.get('reason') not in (WORKFLOW_PIN_MISMATCH, LEGACY_SOURCE_PIN):continue
        group=pool.group(row) if grouped else None
        capacity_group=pool.sandbox_group(row) if grouped else None
        if (pool and row['state'] in ACTIVE and data.get('pool_create') and
                not data.get('workspace_id') and 'pool_create_started_at' not in data):
            # Backfill once before observations update the row's timestamp.
            data['pool_create_started_at']=row['updated']
            row=tasks.update(row['id'],row['revision'],row['state'],data);ledger.save()
        if row['state']=='running' and not result_ready(row):continue
        recovery=data.get('recovery',{})
        if recovery.get('scope')=='observation' and recovery.get('status')=='needs-operator':continue
        if recovery.get('status')=='lookup-pending':continue
        if recovery.get('status')=='retry-scheduled' and (config['paused'] or
                not config['kinds'].get(row['kind'],False) or tasks.clock()<recovery['next_at']):continue
        if row['state'] in {'running','admitting','admission-unknown','provisioning','provision-unknown'}:
            try:
                if sandbox_failure(ledger,cma,row,failure_pool):continue
            except Exception as exc:
                current=tasks.get(row['id']);data=dict(current['data'])
                if recover_transport_exception(ledger,current,exc,config):continue
                data['last_error']=type(exc).__name__+': '+str(exc)[:300]
                tasks.update(current['id'],current['revision'],current['state'],data);ledger.save();continue
        if (row['state']=='failed' and data.get('reason')=='Original CMA response ended failed'
                and data.get('agent_id') and data.get('response_id') and not data.get('credit_checked')):
            continue  # A failed recovery read must not destroy a potentially reusable Agent.
        if row['state']=='held' and row['kind'] in CORRESPONDENCE_KINDS:
            retry_key = legacy_mailbox_hold(row)
            if (retry_key or legacy_thread_hold(row)) and not config['paused'] and config['kinds'].get(row['kind']):
                if supersede_if_covered(row):continue
                # Legacy holds spent their budget without a persisted backoff window.
                data.pop('reason')
                if retry_key:
                    data.pop(retry_key, None)
                row=tasks.update(row['id'],row['revision'],'queued',data);ledger.save()
                # A newly requeued local task joins the next bounded snapshot.
                if local_queued(row, routes):continue
        # Legacy hold recovery immediately above can have just requeued a row.
        if mailbox_retry_waiting(row,tasks.clock()):continue
        if (row['state']=='queued' and row['kind'] in CORRESPONDENCE_KINDS
                and answer_continuation(row) and not config['paused'] and config['kinds'].get(row['kind'])
                and unstarted(row) and supersede_if_covered(row, answers_only=True)):
            continue
        if (capacity_group not in capacity_limited and row['state']=='failed' and data.get('reason')=='CMA provisioning failed; retained original operation'
                and data.get('operation_id') and not data.get('agent_id') and (not data.get('capacity_checked') or
                    (not data.get('runtime_checked') and data.get('runtime_retries',0)<RUNTIME_RETRIES))
                and not config['paused'] and config['kinds'].get(row['kind'],False)):
            with unit(ledger,'advance',row['id'],'capacity-read') as ready:
                if not ready:continue
                try:op=cma.operation(data['operation_id'])
                except Exception:continue
            data.update(operation_error=op.get('error'),runtime_checked=True)
            at_capacity=capacity_failure(op)
            if at_capacity:
                capacity_limited.add(capacity_group)
                if pool and data.get('pool_create'):pool.record_capacity_failure(row)
            if at_capacity and data.get('capacity_retries',0)<CAPACITY_RETRIES:
                tasks.update(row['id'],row['revision'],'queued',requeue(data));ledger.save()
            elif runtime_failure(op) and data.get('runtime_retries',0)<RUNTIME_RETRIES:
                tasks.update(row['id'],row['revision'],'queued',runtime_requeue(data));ledger.save()
            else:
                tasks.update(row['id'],row['revision'],'failed',{**data,'capacity_checked':True});ledger.save()
            continue
        # Repair a single-repository request even when its digest is current.
        # Exhaustion must never let an eligible old pin fall through to claim.
        if (current_policy and not config['paused'] and config['kinds'].get('shortnote')
                and row['kind'] == 'shortnote' and 'policy_revision' not in row['request']
                and ((row['state'] in {'queued', 'credit-wait'} and unstarted(row)) or legacy_staging(row))):
            old_id, state = row['id'], row['state']
            outcome = tasks.legacy_source_pin_status(row, remember=True)
            if outcome in ('eligible-queued', 'eligible-held'):
                if legacy_counts.total() >= LEGACY_SOURCE_PIN_LIMIT:
                    outcome = 'limit'
                elif binding := split_binding():
                    row = tasks.repin(old_id, row['revision'], binding['workflow_hash'], revision,
                                      reason=LEGACY_SOURCE_PIN, policy_revision=current_policy)
                    if credit.block and credit.block.get('probe_task') == old_id:
                        credit.block['probe_task'] = row['id']
                        credit.save()
                    legacy_counts['held' if state == 'held' else 'queued'] += 1
                    ledger.save()
                    updates.append(old_id)
                    if state != 'queued':
                        continue
                    data = dict(row['data'])
                else:
                    outcome = 'workflow-binding'
            if row['id'] == old_id:
                skips['legacy-pin-' + outcome] += 1
                if outcome in ('limit', 'workflow-binding', 'task-history', 'successor-live'):
                    credit.park(old_id)
                    waiting_repin.add(old_id)
                    if state != 'held':
                        continue
        if source_staging_hold(row) and not config['paused'] and config['kinds'].get(row['kind']):
            attempt=sandbox_lifecycle.native('source-staging-retry',task=row,now=tasks.clock())
            if attempt:
                data['source_staging_retries']=attempt
                queued=execution_restart(row,data,data.get('prompt'),'source-staging-'+str(attempt))
                tasks.update(row['id'],row['revision'],'queued',queued)
                ledger.save();updates.append(row['id'])
                print(f"source-staging-retry {row['id']} attempt={attempt}",file=sys.stderr,flush=True)
                continue
        waiting = row['state'] in {'queued', 'held'} and unstarted(row)
        identity_hold = policy_mismatch_hold(row)
        if row['state'] == 'queued':
            if config['paused'] or not config['kinds'].get(row['kind'],False):continue
            if not waiting and not matches_workflow(row, workflow(row['kind'])):
                # Uncertain creation/admission intents keep their original keys.
                tasks.update(row['id'],row['revision'],'held',{**data,'reason':WORKFLOW_CHANGED})
                ledger.save();updates.append(row['id']);continue
        elif waiting or identity_hold:
            if config['paused'] or not config['kinds'].get(row['kind'],False):continue
            # Check the held lineage before any repin can change its registration.
            if row['kind'] == 'shortnote' and data.get('reason') == UPLIFT_HOLD:
                if uplift_recoveries < UPLIFT_RECOVERY_LIMIT:
                    revision = revision or source_head(ENGINE_ROOT)
                    outcome = recover_uplift(tasks, row, revisions, revision, current_policy, read_pinned_workflow)
                    if outcome == 'recovered':
                        uplift_recoveries += 1
                        ledger.save()
                        updates.append(row['id'])
                    else:
                        skips['uplift-' + outcome] += 1
                continue
            stale_hold = waiting and data.get('reason') == WORKFLOW_CHANGED
            if data.get('reason') == WORKFLOW_CHANGED:
                if not stale_hold or (row['id'] not in resumable_holds and row['id'] not in newer_holds):
                    continue
                if row['kind'] not in CORRESPONDENCE_KINDS and held_repins >= WORKFLOW_REPIN_LIMIT:
                    continue
                eligible, newer = resumable_holds, newer_holds
                try:
                    if (held_repins or uplift_recoveries or legacy_counts) and row['kind'] in {'shortnote', 'mathesis'}:
                        eligible, newer = source_notes.current_holds(tasks.db, row)
                    if row['id'] in newer:
                        source_notes.supersede(tasks, row, newer[row['id']])
                except source_notes.WorkflowPlanUnavailable:
                    hold_plan_failed()
                    continue
                if row['id'] in newer:
                    held_repins += 1
                    ledger.save()
                    updates.append(row['id'])
                    continue
                if row['id'] not in eligible:
                    continue
            mismatch = pinned_workflow_mismatch(row, read_pinned_workflow)
            if mismatch or stale_hold:
                bounded = mismatch or row['kind'] not in CORRESPONDENCE_KINDS
                if bounded and held_repins >= WORKFLOW_REPIN_LIMIT:
                    continue
                revision = revision or source_head(ENGINE_ROOT)
                current_hash = request_binding(row['kind'], revision, current_policy)['workflow_hash']
                if row['kind'] in CORRESPONDENCE_KINDS and supersede_if_covered(row):continue
                reason = WORKFLOW_PIN_MISMATCH if mismatch else WORKFLOW_CHANGED
                try:
                    tasks.repin(row['id'], row['revision'], current_hash, revision, reason=reason,
                                policy_revision=current_policy)
                except source_notes.WorkflowPlanUnavailable:
                    hold_plan_failed()
                    continue
                held_repins += int(bounded)
                ledger.save();updates.append(row['id']);continue
        local = local_queued(row, routes)
        if row['state']=='queued' and not local:
            # The account Sandbox limit only blocks creating a Sandbox. With a
            # pool, free slots in existing Sandboxes still admit work (checked
            # after pool.slot below); 2026-11-08 one failed 4th-Sandbox create
            # per tick had idled five free slots for hours.
            if short_on_time(row):continue
            if capacity_group in capacity_limited and not pool:skips['capacity-limited']+=1;recording.admission(row['id'],'capacity-limited',False);continue
            # Cheap global capacity check before gates and full-ledger scans.
            if active_count()>=config['max_active']:skips['max-active']+=1;recording.admission(row['id'],'max-active',False);continue
            current=current_rows();active=[r for r in current if r['state'] in ACTIVE]
            if any(owners(r,mailbox_self)&owners(row,mailbox_self) for r in active):skips['owner-busy']+=1;recording.admission(row['id'],'owner-busy',False);continue
            if len(active)>=config['max_active']:skips['max-active']+=1;recording.admission(row['id'],'max-active',False);continue
            if at_share(row,current,config,
                        lambda candidate:lane_demand(candidate,tasks,config,active,mailbox_self,revisions),
                        correspondence):
                reason='lane-share:'+lane_of(row,config,correspondence)
                skips[reason]+=1;recording.admission(row['id'],reason,False);continue
            if not credit.allow(row,reserve=False):skips['credit']+=1;recording.admission(row['id'],'credit',False);continue
            pool_entry=None
            if pool:
                available,pool_entry=pool.slot(row,cma=cma,rows=current_rows())
                # Cleanup in this group still has its turn. Its admission retry
                # can create a Sandbox after trying the released slots.
                if pool_entry is None and capacity_group in retirement_groups:available=False
                if not available:skips['pool-slot']+=1;recording.admission(row['id'],'pool-slot',False);continue
                if capacity_group in capacity_limited and pool_entry is None:skips['capacity-limited']+=1;recording.admission(row['id'],'capacity-limited',False);continue
        if row['state']=='queued':
            # Local work has no slot. Bound its ledger repairs while preserving
            # the uncapped, in-place repair of CMA work with an admission slot.
            if unstarted(row):
                mismatch = pinned_workflow_mismatch(row, lambda kind, source, policy=None:
                    read_pinned_workflow(kind, source, policy, fetch=not local))
                # Legacy review compatibility must not issue a new Agent with
                # an old digest in its immutable request.
                current_workflow = local_workflow if local else workflow
                stale = row['request']['workflow_hash'] != current_workflow(row['kind'])
                unavailable = mismatch is None
                if mismatch or stale or unavailable:
                    if local and local_repins >= WORKFLOW_REPIN_LIMIT:
                        waiting_repin.add(row['id'])
                        continue
                    revision = revision or source_head(ENGINE_ROOT)
                    try:
                        binding = request_binding(row['kind'], revision, current_policy)
                    except (ValueError, FileNotFoundError):
                        if local:
                            waiting_repin.add(row['id'])
                            continue
                        raise
                    if binding['workflow_hash'] != current_workflow(row['kind']):
                        if local:
                            waiting_repin.add(row['id'])
                            continue
                        skips['workflow-changed'] += 1
                        recording.admission(row['id'],'workflow-changed',False)
                        continue
                    if mismatch or stale or (unavailable and
                            (row['request']['source_revision'], row['request'].get('policy_revision'))
                            != (revision, current_policy)):
                        old_id = row['id']
                        row = tasks.repin(old_id, row['revision'], binding['workflow_hash'], revision,
                                          reason=WORKFLOW_PIN_MISMATCH if mismatch or unavailable else WORKFLOW_CHANGED,
                                          policy_revision=current_policy)
                        if local:local_repins += 1
                        data = dict(row['data'])
                        if old_id in correspondence:
                            correspondence[row['id']] = correspondence[old_id]
                        if credit.block and credit.block.get('probe_task') == old_id:
                            credit.block['probe_task'] = row['id']
                            credit.save()
                        ledger.save();updates.append(old_id)
                    elif unavailable:
                        if local:
                            waiting_repin.add(row['id'])
                            continue
                        skips['workflow-source-unavailable'] += 1
                        recording.admission(row['id'],'workflow-source-unavailable',False)
                        if tick:tick.pending.setdefault('advance', []).append(row['id'])
                        continue
                # Every fresh Agent needs an exact, verified immutable binding.
                # Review migration aliases cannot authorize a new execution.
                verify_request_workflow(row['request'])
                require(row['request']['workflow_hash'] == current_workflow(row['kind']),WORKFLOW_CHANGED)
            if mode_hold(row, config):
                tasks.update(row['id'], row['revision'], 'held', {**data, 'reason': MODE_HOLD})
                ledger.save()
                continue
            from .firstcontact_history import paper_contact_hold
            try:
                # Repinning can restore a continuation's parent registration;
                # validate the resulting request and lineage before claiming it.
                with gate_reads(local_tables) if local else nullcontext():
                    hold = paper_contact_hold(row, ROOT)
                    if not hold:queued_gates(row,tasks,revisions)
            except ValueError as exc:
                if not local:
                    skips['gate-held']+=1
                    recording.admission(row['id'],'gate-held',False)
                tasks.update(row['id'],row['revision'],'held',{**data,'reason':str(exc)});ledger.save();continue
            if hold:
                tasks.update(row['id'],row['revision'],'held',{**data,**hold})
                ledger.save();continue
            # Local preparation is read-only. In conversion mode the coordinator
            # owns a bounded mailbox check for local first contacts as well.
            if local:
                if row['kind'] != 'firstcontact' or not thread_reply:
                    continue
            else:
                if not credit.allow(row,reserve=not grouped):skips['credit']+=1;recording.admission(row['id'],'credit',False);continue
                skips['passed-gates:'+row['kind']]+=1
                recording.admission(row['id'],'passed-gates',True)
            inputs=row['request']['inputs']
            resolve_thread=row['kind'] in {'reply','research'} and inputs.get('thread_ref') and not inputs.get('thread')
            cache_history = row['kind'] == 'firstcontact' and thread_reply
            history_binding = [row['revision'], history_freshness]
            needs_history = (row['kind'] == 'firstcontact' and
                             (not cache_history or data.get('paper_held_history_revision') != row['revision']
                              or not firstcontact_history.fresh(data.get('mailbox_history'),
                                                                tasks.clock(), history_freshness)))
            if local and not recheck.due(tasks, 'paper-held-local-history', row['id'], history_binding):
                continue
            if local and not needs_history:
                continue
            if resolve_thread or needs_history:
                label='Thread resolution' if resolve_thread else 'First-contact mailbox history'
                retries_key='resolution_retries' if resolve_thread else 'mailbox_history_retries'
                if not resolve_thread:
                    data['mailbox_history']=firstcontact_history.snapshot(tasks.clock)
                with unit(ledger,'advance',row['id'],'thread-resolution' if resolve_thread else 'firstcontact-history') as ready:
                    if not ready:continue
                    try:
                        if mailbox is None:
                            from .mailbox import configured
                            mailbox=configured(config,ROOT)
                        if resolve_thread:
                            from .thread_staging import resolve
                            data['thread_inputs']=resolve(row,mailbox,ledger,ROOT)
                        else:
                            if not history_tick_started:
                                mailbox.begin_history_tick()
                                history_tick_started=True
                            with measure(ledger,'firstcontact-history'):
                                firstcontact_history.resolve(row,mailbox,ledger,ROOT,data['mailbox_history'])
                        if local:
                            hold = paper_contact_hold({**row, 'data': data}, ROOT)
                            if hold:
                                tasks.update(row['id'],row['revision'],'held',{**data,**hold})
                            else:
                                # A clean observation must leave in-flight local result bindings intact.
                                recheck.defer(tasks, 'paper-held-local-history', row['id'],
                                              history_binding, history_freshness)
                            ledger.save()
                            continue
                        if cache_history:
                            data['paper_held_history_revision'] = row['revision'] + 1
                        if resolve_thread:mailbox_retry_succeeded(data, retries_key)
                        data.pop('last_error',None)
                        row=tasks.update(row['id'],row['revision'],'queued',data)
                        if resolve_thread:row=tasks.supersede_reply_drafts(row['id'])
                        ledger.save()
                    except Exception as exc:
                        if local:
                            ledger.connector_errors.append({'connector': 'local first-contact mailbox history',
                                                            'error': type(exc).__name__})
                            continue
                        if resolve_thread:
                            state, retry_data = mailbox_retry_data(data, label, retries_key, exc, tasks.clock())
                        else:
                            transient = (exc.code in TRANSIENT_HTTP if isinstance(exc, HTTPError) else
                                         isinstance(exc, (URLError, TimeoutError, ConnectionError)))
                            retries = data.get(retries_key, 0)
                            diagnostic = type(exc).__name__+': '+str(exc)[:300]
                            if transient and retries < RESOLUTION_RETRIES:
                                state, retry_data = 'queued', {
                                    **data, retries_key: retries+1, 'last_error': label+' retry: '+diagnostic}
                            else:
                                state, retry_data = 'held', {**data, 'reason': label+' failed: '+diagnostic}
                        tasks.update(row['id'],row['revision'],state,retry_data)
                        ledger.save();continue
                # History can exclude one author while leaving eligible coauthors.
                # Persist the paper hold before claim or any drafting Agent call.
                hold = paper_contact_hold(row, ROOT)
                if hold:
                    tasks.update(row['id'],row['revision'],'held',{**data,**hold})
                    ledger.save();continue
            # Replies need the same fresh, coordinator-owned mailbox evidence as
            # first contacts, but their counterpart addresses come from every
            # hydrated current/prior conversation rather than recipient_emails.
            if row['kind']=='reply' and (data.get('thread_inputs', {}).get('thread') or
                                         row['request']['inputs'].get('thread')):
                data['mailbox_history']=firstcontact_history.snapshot(tasks.clock)
                with unit(ledger,'advance',row['id'],'reply-mailbox-history') as ready:
                    if not ready:continue
                    try:
                        if mailbox is None:
                            from .mailbox import configured
                            mailbox=configured(config,ROOT)
                        if not history_tick_started:
                            mailbox.begin_history_tick()
                            history_tick_started=True
                        with measure(ledger,'reply-mailbox-history'):
                            firstcontact_history.resolve_reply(row,mailbox,ledger,ROOT,data['mailbox_history'])
                        mailbox_retry_succeeded(data, 'mailbox_history_retries')
                        data.pop('last_error',None)
                        row=tasks.update(row['id'],row['revision'],'queued',data);ledger.save()
                    except Exception as exc:
                        state, retry_data = mailbox_retry_data(
                            data, 'Reply mailbox history', 'mailbox_history_retries', exc, tasks.clock())
                        tasks.update(row['id'],row['revision'],state,retry_data)
                        ledger.save();continue
            # Pool revival, workflow checks and mailbox reads can consume the reserve.
            if short_on_time(row):continue
            with unit(ledger,'advance',row['id'],'claim') as ready:
                if not ready:continue
                require(not local_queued(row, routes), 'Local task kind cannot be claimed for CMA')
                if grouped:credit.probe(row)
                row=tasks.claim(row['id'],config['max_active'],mailbox_self)
                profile=dict(config['agent_template'].get('profile',{}))
                profile['system_prompt']='You execute one private Outreach task. Read AGENTS.md and managed/WORKSPACE.md. Never send or publicly publish. All judgments require evidence.'
                body={**config['agent_template'],'name':'outreach-'+row['id'],'profile':profile}
                if pool_entry:
                    body={k:v for k,v in body.items() if k not in {'image','repository','sandbox_id','machine_included'}}
                    body['workspace_id']=pool_entry['workspace_id']
                # repository auto-setup pins CMA's default OAuth connection. Its
                # measured 404 for our private repo creates an irrelevant approval
                # wait; the task prompt stages the pinned source through the actual
                # existing PAT connection instead.
                retries=row['data'].get('capacity_retries',0)
                data={**row['data'],'create_body':body,'create_key':'outreach-create-'+row['request_hash']+
                      ('-'+pool_entry['workspace_id'] if pool_entry else '')+('-r%d'%retries if retries else '')+
                      ('-admission%d'%row['data']['admission_rejections'] if row['data'].get('admission_rejections') else '')+
                      ('-sandbox%d'%row['data']['sandbox_failures'] if row['data'].get('sandbox_failures') else '')+
                      ('-runtime%d'%row['data']['runtime_retries'] if row['data'].get('runtime_retries') else '')+
                      ('-credit-recovery' if row['data'].get('credit_recovered') else '')+
                      ('-execution-'+row['data']['execution_restart'] if row['data'].get('execution_restart') else '')}
                # Even without local_kinds, retries must reuse the original key and placement.
                if row['data'].get('create_key'):
                    data['create_key']=row['data']['create_key']
                    data['create_body']=row['data'].get('create_body',body)
                    pool_entry=None
                elif pool_entry:
                    data.update(pool_sandbox_id=pool_entry['sandbox_id'],sandbox_id=pool_entry['sandbox_id'],
                                workspace_id=pool_entry['workspace_id'])
                elif pool:
                    data['pool_create']=True
                    data.setdefault('pool_create_started_at',tasks.clock())
                if grouped:
                    data['pool_group']=group
                    if row['id'] in correspondence:
                        data['pool_lane']='correspondence'
                    else:
                        data.pop('pool_lane',None)
                if retries:data.update(capacity_retries=retries,previous_operations=row['data'].get('previous_operations',[]))
                row=tasks.update(row['id'],row['revision'],'provisioning',data)
                if pool_entry:pool.assigned(pool_entry)
                if pool:pool.observe_live(current_rows())
                ledger.save()
        try:
            if row['state']=='approved' or original.get('retry_no_reply'):
                if original.get('retry_no_reply') and supersede_if_covered(row):continue
                data.pop('owner_question_blockers', None)
                try:
                    if row['kind'] == 'mathesis':
                        note_revisions.gate(row, tasks)
                    source_gate(row['request'],tasks,ROOT)
                    note_closure.source_gate(row['request'],tasks,data.get('result'))
                    parent_gate(row['request'],tasks)
                    paper_gate(row['request'],ROOT)
                    owner_gate(row['request'],ROOT)
                    from .thread_staging import gate as thread_gate
                    thread_gate(row['request'],ROOT,data.get('thread_inputs'))
                except ValueError as exc:
                    tasks.update(row['id'],row['revision'],'held',{**data,'reason':str(exc)});ledger.save();continue
                if row['kind']=='firstcontact':
                    try:
                        if data.get('result',{}).get('routing',{}).get('mail')!='none':
                            firstcontact_gate({**row['request'], 'inputs':effective_inputs(row)},ROOT)
                    except ValueError as exc:
                        tasks.update(row['id'],row['revision'],'held',{**data,'reason':str(exc)});ledger.save();continue
                # These adapters are deliberately deferred. Review is a quality
                # decision; no mailbox/publication permission is synthesized.
                override=mail_routing_override(row,suffixes)
                state=approved_route(row,override)
                data.pop('routing_override',None)
                if override is not None:data['routing_override']=override
                if state=='no-reply':
                    tasks.route_no_reply(row,data)
                else:
                    if state=='awaiting-user' and row['kind'] in CORRESPONDENCE_KINDS:
                        data.setdefault('owner_question_opened_at',tasks.clock())
                    tasks.update(row['id'],row['revision'],state,data)
                ledger.save()
                updates.append(row['id']);continue
            if not credit.block and not credit.stopped and malformed_result(row):
                with unit(ledger,'advance',row['id'],'repair') as ready:
                    if not ready:continue
                    row=queue_result_repair(ledger,row,config,mailbox_self)
            data=dict(row['data'])
            if row['state'] in {'provisioning','provision-unknown'}:
                with unit(ledger,'advance',row['id'],'provision') as ready:
                    if not ready:continue
                    if not data.get('operation_id'):
                        if not credit.allow(row):continue
                        if sandbox_lifecycle.quota_waiting(row):
                            data=sandbox_lifecycle.native('create-attempt',task=row,now=tasks.clock())
                            row=tasks.update(row['id'],row['revision'],row['state'],data)
                        with measure(ledger,'provision-checkpoint'):
                            cma_journal.checkpoint(ledger,'create',data['create_key'],row)
                        try:
                            with measure(ledger,'provision-create'):
                                op=cma.create(data['create_body'],data['create_key'])
                        except Exception as exc:
                            status=getattr(exc,'code',None)
                            if (pool and data.get('pool_create') and status==429 and
                                    pool.replacement_quota(row,status,canonical(rejection_detail(exc)))):continue
                            if (pool and data.get('pool_sandbox_id') and isinstance(status,int) and
                                    400<=status<500 and status not in TRANSIENT_HTTP):
                                pool.drop(data['pool_sandbox_id'])
                                tasks.update(row['id'],row['revision'],'queued',workspace_requeue(data));ledger.save();continue
                            raise
                        data['operation_id']=op['id']
                        row=tasks.update(row['id'],row['revision'],'provisioning',data);ledger.save()
                    with measure(ledger,'provision-operation'):
                        op=cma.operation(data['operation_id'])
                    if observation_recovered(data):
                        row=tasks.update(row['id'],row['revision'],row['state'],data);ledger.save()
                    if op.get('agent_id'):
                        data['agent_id']=op['agent_id']
                        row=tasks.update(row['id'],row['revision'],'provisioning',data)
                        if sandbox_failure(ledger,cma,row,failure_pool):continue
                    if op['status']=='failed':
                        at_capacity=capacity_failure(op)
                        if at_capacity:
                            capacity_limited.add(capacity_group)
                            if pool and data.get('pool_create'):pool.record_capacity_failure(row)
                        if at_capacity and data.get('capacity_retries',0)<CAPACITY_RETRIES:
                            # No Agent was created; retry later under a new idempotency key.
                            tasks.update(row['id'],row['revision'],'queued',requeue(data));ledger.save();continue
                        if runtime_failure(op) and data.get('runtime_retries',0)<RUNTIME_RETRIES:
                            tasks.update(row['id'],row['revision'],'queued',runtime_requeue(data));ledger.save();continue
                        row=tasks.update(row['id'],row['revision'],'failed',{**data,
                            'operation_error':op.get('error'),'capacity_checked':True,'runtime_checked':True,
                            'reason':'CMA provisioning failed; retained original operation'});ledger.save()
                        data=dict(row['data'])
                    elif op['status']!='succeeded':continue
                    else:
                        require(bool(op.get('agent_id')),'Lifecycle succeeded without Agent ID')
                        data['agent_id']=op['agent_id']
                        row=tasks.update(row['id'],row['revision'],'provisioning',data);ledger.save()
                        if data.get('pool_create'):
                            data['sandbox_id']=data.get('sandbox_id') or cma.sandbox_of(data['agent_id'])
                            row=tasks.update(row['id'],row['revision'],'provisioning',data)
                            if sandbox_failure(ledger,cma,row,failure_pool):continue
                            row=tasks.update(row['id'],row['revision'],'provisioning',data);ledger.save()
                            workspaces=cma.request('/api/v1/sandboxes/'+data['sandbox_id']+'/workspaces')
                            if not workspaces['items']:continue
                            data.update(pool_sandbox_id=data['sandbox_id'],workspace_id=workspaces['items'][0]['id'])
                            pool.remember(data['sandbox_id'],data['workspace_id'],row)
                            pool.clear_capacity_failure(row)
                        elif not data['create_body'].get('workspace_id') and not data['create_body'].get('sandbox_id'):
                            data['owned_sandbox_id']=cma.sandbox_of(data['agent_id'])
                        with measure(ledger,'provision-prompt'):
                            if row['kind']=='shortnote':
                                from .source_notes import sibling_inventory
                                row['data']['sibling_inventory']=sibling_inventory(tasks,row['id'])
                            if row['kind'] in {'reply','firstcontact','mathesis'}:
                                from .source_notes import note_bindings
                                data['note_bindings']=row['data']['note_bindings']=note_bindings(tasks,row['id'])
                            prompt=prepare_task_prompt(row,ledger.releases,folder,config,oracle_capacity)
                        if row['data'].get('prompt_offload'):data['prompt_offload']=row['data']['prompt_offload']
                        data.update(prompt=prompt,command_key='outreach-command-'+row['request_hash'],
                                    inputs_bundle={'status':'new'})
                        if data.get('admission_rejections'):data['command_key']+='-admission'+str(data['admission_rejections'])
                        if data.get('credit_recovered'):data['command_key']+='-credit-recovery'
                        if data.get('execution_restart'):data['command_key']+='-execution-'+data['execution_restart']
                        row=tasks.update(row['id'],row['revision'],'admitting',data);ledger.save()
            # Saved continuations already observed this Agent before admission.
            if row['state']=='admitting' and not pending_turn(data) and sandbox_failure(ledger,cma,row,failure_pool):continue
            if row['state']=='credit-wait':
                if (config['paused'] or not config['kinds'].get(row['kind'],False)
                        or data.get('credit_retry_exhausted') or not credit.allow(row)):continue
                credit.probe(row)
                row=tasks.update(row['id'],row['revision'],'admitting',data);ledger.save()
            if row['state'] in {'admitting','admission-unknown'}:
                with unit(ledger,'advance',row['id'],'admit') as ready:
                    if not ready:continue
                    if not credit.allow(row):continue
                    credit.probe(row)
                    if data.get('admission_rejection_ticks',0)>=3:
                        admission_rejected(ledger,cma,row,None);continue
                    if data.get('inputs_bundle',{}).get('status') in {'new','pending'}:
                        split = bool(row['request'].get('policy_revision'))
                        roots = {'source_revision': ENGINE_ROOT if split else ROOT, 'policy_revision': ROOT}
                        row = inputs_bundle.deliver(ledger,cma,row,folder,roots,agent_paths(split))
                        data = dict(row['data'])
                        if data['inputs_bundle']['status']=='pending' or (tick and tick.clock()>=tick.limit()):continue
                    command=admission_command(data)
                    with measure(ledger,'admit-checkpoint'):
                        cma_journal.checkpoint(ledger,'admit',command['command_key'],row)
                    if tick and tick.clock()>=tick.limit():continue
                    try:
                        with measure(ledger,'admit-receipt'):
                            receipt=cma.admit(data['agent_id'],command['prompt'],command['command_key'])
                    except Exception as exc:
                        status=getattr(exc,'code',None)
                        if status==409 and command is pending_turn(data):
                            body=rejection_detail(exc)['body']
                            if isinstance(body,str):
                                try:body=json.loads(body)
                                except ValueError:body={}
                            if turn_admission_stopped(ledger,row,http_status=status,body=body):continue
                        if (status==409 and command is not data and agent_retired(data)
                                and data.get('recovery',{}).get('status')=='retry-scheduled'):
                            # A scheduled retry targeted an Agent that cleanup already
                            # stopped; CMA rejects every new turn. Restart it once.
                            if command['prompt']!=data.get('prompt'):
                                data['reason']='Original Agent retired; correction context requires local takeover'
                                data['recovery']={**data['recovery'],'status':'needs-operator',
                                                  'reason':data['reason'],'suggested_exit':'local-codex'}
                                tasks.update(row['id'],row['revision'],'failed',data);ledger.save(force=True);continue
                            label=data['recovery'].get('error_class','retry')+'-'+str(data['recovery'].get('attempts',0))
                            data.pop('last_error',None)
                            tasks.update(row['id'],row['revision'],'queued',
                                         execution_restart(row,data,command['prompt'],label))
                            ledger.save(force=True);continue
                        if status==409 and pool:
                            # Replay the exact admission during a bounded wait.
                            # Afterwards use normal rejection recovery, which
                            # confirms deletion before creating another Agent.
                            legacy=(row['state']=='admission-unknown' and
                                    '409' in str(data.get('last_error','')))
                            data.setdefault('admission_conflict_since',row['updated'] if legacy else tasks.clock())
                            if tasks.clock()-data['admission_conflict_since']>=POOL_WAIT_SECONDS:
                                data['admission_rejection_ticks']=max(2,data.get('admission_rejection_ticks',0))
                                row=tasks.update(row['id'],row['revision'],row['state'],data)
                                admission_rejected(ledger,cma,row,exc);continue
                            row=tasks.update(row['id'],row['revision'],row['state'],data)
                        if isinstance(status,int) and 400<=status<500 and status not in TRANSIENT_HTTP|{409}:
                            admission_rejected(ledger,cma,row,exc);continue
                        raise
                    if command is not data:command.update(receipt)
                    observation_recovered(data)
                    if data.get('recovery',{}).get('status')=='retry-scheduled':
                        data['recovery']={**data['recovery'],'status':'retrying'}
                    data.update(receipt);data['response_started_at']=tasks.clock();row=tasks.update(row['id'],row['revision'],'running',data);ledger.save()
            if row['state']=='running':
                if not result_ready(row):continue
                with unit(ledger,'advance',row['id'],'result') as ready, \
                        recheck.attempt(ledger,'result',row['id'],data.get('response_id')) as skip_backoff:
                    if not ready:continue
                    result_started=advance_clock()
                    saved=data.get('completed_response',{})
                    response=({'status':'completed'} if saved.get('response_id')==data['response_id']
                              else cma.response(data['response_id']))
                    if observation_recovered(data):
                        row=tasks.update(row['id'],row['revision'],'running',data);ledger.save()
                    if response['status'] in {'queued','in_progress'}:
                        credit.accepted(row,response)
                        runtime_guard(ledger,cma,row,response,config)
                        continue
                    data['response_status']=response['status']
                    if credit_failure(response):
                        credit.observe(row['id'])
                        queue_credit_retry(ledger,row,response);continue
                    credit.settled(row['id'])
                    data['response_error']=response.get('error')
                    if response['status']!='completed':
                        row=recover_execution_failure(ledger,row,response,config)
                        data=dict(row['data'])
                        if row['state']!='failed':continue
                    else:
                        if data.get('recovery'):data['recovery']={**data['recovery'],'status':'recovered'}
                        text=saved['text'] if saved.get('response_id')==data['response_id'] else output_text(response)
                        if saved.get('response_id')!=data['response_id']:
                            data['completed_response']={'response_id':data['response_id'],'text':text}
                            row=tasks.update(row['id'],row['revision'],'running',data);ledger.save()
                        if defer_collections and row['id'] not in collecting:
                            collections.append(row)
                            continue
                        preserving_hold_artifacts=False
                        try:
                            result=json.loads(text);validate_result(result,row)
                            source_gate(row['request'],tasks,ROOT)
                            note_closure.source_gate(row['request'],tasks,result)
                            parent_gate(row['request'],tasks)
                            paper_gate(row['request'],ROOT)
                            owner_gate(row['request'],ROOT)
                            from .thread_staging import gate as thread_gate
                            thread_gate(row['request'],ROOT,data.get('thread_inputs'))
                            identities={artifact_key(ledger.releases,a) for a in result['artifacts']}
                            progress={key:status for key,status in data.get('artifact_progress',{}).items()
                                      if key in identities}
                            data['artifact_progress']=progress
                            previous_seconds=data.get('artifact_collection',{}).get('seconds_spent',0)
                            progress_dirty=False

                            def checkpoint_artifacts(stopped=False):
                                nonlocal row, progress_dirty, last_artifact_save
                                now=advance_clock()
                                collection={'total':len(result['artifacts']),
                                            'seconds_spent':round(previous_seconds+now-result_started,3)}
                                if (progress!=row['data'].get('artifact_progress',{}) or
                                        stopped and collection!=row['data'].get('artifact_collection')):
                                    data['artifact_collection']=collection
                                    row=tasks.update(row['id'],row['revision'],row['state'],data)
                                    progress_dirty=True
                                if stopped or (tick and progress_dirty and
                                               now-last_artifact_save>=ARTIFACT_SAVE_INTERVAL):
                                    ledger.save(force=True)
                                    last_artifact_save=advance_clock()
                                    progress_dirty=False
                                elif not tick:
                                    ledger.save()

                            preserving_hold_artifacts=result['outcome']=='hold' and bool(result['artifacts'])
                            presentation={}
                            complete=verify_artifacts(result,ledger.releases,folder,cma,data['agent_id'],
                                progress=progress,checkpoint=checkpoint_artifacts,tick=tick,
                                unit_deadline=result_started+unit_seconds if tick else None,
                                shortnote=row['kind']=='shortnote',presentation=presentation,request=row['request'])
                            if not complete:
                                if tick.clock()>=tick.limit():
                                    tick.allow('advance',row['id'])
                                else:
                                    pending=tick.pending.setdefault('advance',[])
                                    if row['id'] not in pending:pending.append(row['id'])
                                checkpoint_artifacts(stopped=True)
                                skip_backoff()
                                continue
                            validate_result(result,row,allow_packet_artifact=False)
                        except (ValueError,KeyError,TypeError) as exc:
                            data.pop('last_error',None)
                            data.update(response_text=text,repair_error=str(exc),repair_attempts=data.get('repair_attempts',0),
                                        reason=RESULT_REPAIR_REASON+str(exc)[:300])
                            if data['repair_attempts']>=RESULT_REPAIR_LIMIT:
                                data['reason']+=' (automatic repair limit reached: 2 attempts)'
                            row=tasks.update(row['id'],row['revision'],'held',data);ledger.save()
                            result=None
                            if preserving_hold_artifacts:
                                # Even on the last repair, report the failed readback before a later cleanup pass.
                                continue
                        if result is not None:
                            data.pop('reason',None);data.pop('repair_error',None);data.pop('last_error',None)
                            data.pop('artifact_progress',None)
                            data.pop('artifact_collection',None)
                            data.pop('completed_response',None)
                            data['result']=result
                            if source_staging_hold({**row,'state':'held','data':data}):
                                data['source_staging_held_at']=tasks.clock()
                            state=collected_state(data,presentation,tasks,row)
                            row=tasks.update(row['id'],row['revision'],state,data);ledger.save()
            cleanup=data.get('cleanup',{})
            # Retain malformed deliveries through two correction turns, then
            # free their Agent/Sandbox while keeping the final response visible.
            exhausted=malformed_result(row) and data.get('repair_attempts',0)>=RESULT_REPAIR_LIMIT
            repair_pending=(row['state']!='failed' and bool(data.get('agent_id') and data.get('response_id'))
                            and 'result' not in data and not exhausted)
            owned_sandbox=pool.owned_sandbox(data) if pool else data.get('owned_sandbox_id')
            if data.get('pool_sandbox_id'):owned_sandbox=None
            agent_inflight=not cleanup.get('deleted') and cleanup.get('delete_outcome')=='accepted'
            retry_sandbox=retire_sandbox(data)
            needs_retire=(row['state'] not in ACTIVE and not repair_pending and data.get('agent_id') and
                          (not cleanup.get('deleted') or (owned_sandbox and not cleanup.get('sandbox_retired'))))
            # Only a row that would call retire in this tick is fenced; rows that
            # are not due or are on an operator check keep their revision.
            rearm=(needs_retire and cleanup.get('operator_check') and not agent_inflight and
                   tasks.clock()>=cleanup.get('next_at',0) and
                   sandbox_lifecycle.rearm_candidate(cleanup,data['agent_id']))
            due_retire=(needs_retire and (rearm or agent_inflight or
                        (not cleanup.get('operator_check') and cleanup.get('cleanup_attempts',0)<RETIRE_TASK_RETRIES)) and
                        tasks.clock()>=cleanup.get('next_at',0))
            if due_retire and retry_sandbox in deferred_sandboxes:
                # One slow call fences this Sandbox for the rest of the tick.
                # Carry the row through ordinary fairness bookkeeping without
                # spending an attempt or increasing its exponential delay.
                retry_at=max(cleanup.get('next_at',0),deferred_sandboxes[retry_sandbox])
                data['cleanup']={**cleanup,'next_at':retry_at}
                tasks.update(row['id'],row['revision'],row['state'],data);ledger.save()
                retire_deferred(row['id'],retry_sandbox,retry_at)
                continue
            if due_retire and recheck.due(tasks,'retire',row['id'],data['agent_id']):
                if not retirement_ready():continue
                # Deleting an Agent can destroy the only remaining artifact copy.
                # Preserve verified result/readback (or exhausted repair evidence) first.
                with unit(ledger,'advance',row['id'],'retire') as ready, \
                        (nullcontext() if retry_sandbox else
                         recheck.attempt(ledger,'retire',row['id'],data['agent_id'])), retirement_time():
                    if not ready:continue
                    if pool:pool.observe_live(current_rows())
                    if rearm:
                        routing_check=cleanup['operator_check'].get('kind')=='cma-sandbox-cleanup'
                        data['cleanup']=cleanup=sandbox_lifecycle.probe(
                            cma,cleanup,data,owned_sandbox,tasks.clock())
                        row=tasks.update(row['id'],row['revision'],row['state'],data);ledger.save()
                        if cleanup.get('deleted'):
                            print('cleanup-probe-gone',row['id'],file=sys.stderr,flush=True)
                            continue
                        if cleanup.get('operator_check'):continue
                        reason='unclassified-404' if routing_check else 'agent_not_ready'
                        print('cleanup-rearm',row['id'],reason,file=sys.stderr,flush=True)
                    retire_key='outreach-retire-'+row['request_hash']
                    if data.get('execution_restart'):retire_key+='-execution-'+data['execution_restart']
                    prior_attempts=cleanup.get('cleanup_attempts',0)
                    acknowledgement=cleanup.get('operator_check_acknowledged')
                    if acknowledgement:retire_key+='-ack-'+acknowledgement
                    if cleanup:retire_key+=sandbox_lifecycle.native('retire-suffix',cleanup=cleanup)
                    cma_journal.checkpoint(ledger,'retire',retire_key,row)
                    inputs_bundle.delete_bundle(cma,data,task=row['id'],tick=tick)
                    retire_started=advance_clock();retire_timed_out=False
                    try:
                        previous=cleanup
                        if cleanup.get('not_ready_pending'):
                            previous={**cleanup,'observation_sandbox_id':
                                      data.get('pool_sandbox_id') or data.get('sandbox_id')}
                        result=cma.retire(data['agent_id'],retire_key,owned_sandbox,
                                          previous=previous,now=tasks.clock())
                    except Exception as exc:
                        # A lost transport response is an observation failure;
                        # recover it under the original handle/key instead of
                        # spending the lifecycle refusal budget.
                        retire_timed_out=isinstance(exc,(TimeoutError,ConnectionError))
                        slow=retire_timed_out or advance_clock()-retire_started>=recheck.SLOW_SECONDS
                        if retry_sandbox and slow:
                            result={**cleanup,'deleted':False,
                                    'cleanup_attempts':prior_attempts,
                                    'cleanup_error':type(exc).__name__+': '+str(exc)[:300]}
                        elif recover_cleanup_transport_exception(ledger,row,exc,config):
                            continue
                        else:
                            attempts=prior_attempts+1
                            result={**cleanup,'agent_id':data['agent_id'],
                                    'deleted':False,'cleanup_attempts':attempts,
                                    'cleanup_error':type(exc).__name__+': '+str(exc)[:300]}
                            if attempts>=RETIRE_TASK_RETRIES:
                                result['operator_check']={'kind':'cma-agent-cleanup',
                                    'agent_id':data['agent_id'],
                                    'reason':'Agent retirement raised errors after three bounded attempts'}
                    else:
                        result=sandbox_lifecycle.native('retire-outcome',cleanup=cleanup,result=result,
                            agent=data['agent_id'],owned=bool(owned_sandbox),now=tasks.clock())
                    if acknowledgement:result['operator_check_acknowledged']=acknowledgement
                    if retry_sandbox and (retire_timed_out or advance_clock()-retire_started>=recheck.SLOW_SECONDS):
                        result=sandbox_lifecycle.native('retire-backoff',cleanup=result,now=tasks.clock())
                        deferred_sandboxes[retry_sandbox]=result['next_at']
                        recheck.defer(tasks,'retire',row['id'],data['agent_id'],result['retire_backoff_seconds'])
                        retire_deferred(row['id'],retry_sandbox,result['next_at'])
                    data['cleanup']=result
                    row=tasks.update(row['id'],row['revision'],row['state'],data);ledger.save()
        except Exception as exc:
            # Keep the original operation/response/key on every uncertain call.
            current=tasks.get(row['id'])
            if recover_transport_exception(ledger,current,exc,config):continue
            data={**current['data'],'last_error':type(exc).__name__+': '+str(exc)[:300]}
            state={'provisioning':'provision-unknown','admitting':'admission-unknown'}.get(current['state'],current['state'])
            tasks.update(row['id'],current['revision'],state,data);ledger.save()
        updates.append(row['id'])
    tasks.prune_legacy_pin_status()
    if recording.enabled():recording.emit({'event': 'admission', 'gate': 'coordinator', 'decisions': dict(sorted(skips.items()))})
    reconcile_local_probe()
    if routes:
        queued, waiting = Counter(), Counter()
        for row in current_rows():
            if local_queued(row, routes):
                stale = row['request']['workflow_hash'] != local_workflow(row['kind'])
                counts = waiting if stale or row['id'] in waiting_repin else queued
                counts[row['kind']] += 1
        for label, counts in [('queued', queued), ('waiting-repin', waiting)]:
            if counts:
                print(f"local-kinds {label}={counts.total()} kinds={','.join(sorted(counts))}",
                      file=sys.stderr, flush=True)
    if current_policy and config['kinds'].get('shortnote'):
        print(f"legacy-source-pins queued={legacy_counts['queued']} held={legacy_counts['held']}",
              file=sys.stderr, flush=True)
    if skips:print('admission-skips '+json.dumps(dict(sorted(skips.items()))),file=sys.stderr,flush=True)
    if pool:pool.report_agents(current_rows())
    if pool and pool.memory and not tick:pool.memory.report(current_rows())
    with phase(ledger,'pool-idle'):
        if pool:pool.idle(cma,rows=current_rows())
    return updates


def stage(value,prefix,releases,folder):
    releases.ensure()
    path=Path(folder)/(prefix+'-'+digest(value)+'.json');path.write_text(canonical(value))
    releases.upload(path)
    path.unlink()
    return {'release':getattr(releases,'tag',TAG),'asset':path.name,'sha256':digest(value)}


def review_key():
    secret=os.environ.get('OUTREACH_REVIEW_KEY')
    key_path=Path(os.environ.get('OUTREACH_REVIEW_KEY_FILE',str(Path.home()/'.config/trureturing-outreach/review.key')))
    if not secret and key_path.is_file():secret=key_path.read_text().strip()
    require(bool(secret),'Configure the local reviewer-only key file or OUTREACH_REVIEW_KEY')
    return secret


def review_digest(work, root=ROOT):
    """Summarize the review inventory without opening or mutating the ledger."""
    from .registry import people
    snapshot = work if isinstance(work, dict) else {}
    try:
        persons = people(root)
    except (OSError, ValueError, KeyError, TypeError):
        try:
            rows = json.loads((Path(root) / 'tables' / 'contacts.json').read_text()).get('contacts', [])
        except (OSError, ValueError, TypeError):
            rows = []
        persons = [{**row, 'emails': sorted(set([row.get('email')] +
                    list((row.get('relationship') or {}).get('aliases') or [])))}
                    for row in rows if isinstance(row, dict) and row.get('email')]
    by_id = {p['id']: p['name'] for p in persons}
    by_email = {address: p['name'] for p in persons for address in p['emails']}

    def names(request, result=None):
        inputs = request.get('inputs', {}) if isinstance(request, dict) else {}
        values = [request.get('owner'), *inputs.get('owner_ids', [])]
        labels = []
        for value in values:
            if not value:
                continue
            if value in by_id:
                labels.append(by_id[value])
            elif isinstance(value, str) and '@' in value and value.casefold() in by_email:
                labels.append(by_email[value.casefold()])
            else:
                labels.append(str(value))
        result_id = inputs.get('result', {}).get('id') if isinstance(inputs.get('result'), dict) else inputs.get('result_id')
        if not result_id and isinstance(result, dict):
            result_id = result.get('id') or result.get('result_id')
        if result_id:
            labels.append(str(result_id))
        return ', '.join(dict.fromkeys(labels)) or '—'

    covered_by = {row.get('task_id'): row.get('covering_note_task_id')
                  for row in snapshot.get('note_coverage_overlap', []) or [] if isinstance(row, dict)}
    items = []
    for item in snapshot.get('reviews', []) or []:
        request = item.get('request') or {}
        result = item.get('result') or {}
        inputs = request.get('inputs') or {}
        kind = request.get('kind', item.get('kind', 'unknown'))
        if (kind == 'submission' and result.get('outcome') == 'completed'
                and not item.get('submission_review_requested')):
            continue
        binding = item.get('binding') or {}
        flags = []
        report = result.get('report', '')
        brief = result.get('owner_brief') or {}
        headline = result.get('headline') or brief.get('summary_zh') or report.split('. ', 1)[0]
        headline = ' '.join(headline.split())[:200]
        audits = result.get('self_audit') or []
        if not isinstance(audits, list):audits = []
        reason = (inputs.get('review_feedback') or {}).get('reason')
        feedback = 'feedback —'
        if isinstance(reason, str):
            # Adjacent labels can share whitespace, including a newline.
            points = set(re.findall(r'(?<!\S)(\d+)\.\s', reason))
            passed = {audit['check'].split()[1] for audit in audits if isinstance(audit, dict)
                      and re.fullmatch(r'feedback \d+', audit.get('check', '')) and audit.get('status') == 'pass'}
            resolved, total = len(points & passed), len(points)
            feedback = f'feedback {resolved}/{total}'
            if resolved < total:flags.append(f'feedback unresolved: {total-resolved}/{total}')
        hold_reason = item.get('reason') or result.get('report', '')
        if result.get('outcome') == 'hold' or item.get('state') == 'held':
            flags.append('agent hold: ' + ' '.join(str(hold_reason).split())[:80])
        if any(isinstance(audit, dict) and audit.get('status') == 'fail' for audit in audits):
            flags.append('self_audit fail')
        task_key = binding.get('task_id') or request.get('id') or item.get('task_id', '')
        if covered_by.get(task_key):
            flags.append('covered by PASSed note ' + str(covered_by[task_key]))
        routing = result.get('routing') or {}
        if routing.get('mail') == 'owner':
            flags.append('routing owner')
        try:
            current_hash = workflow(kind)
        except (KeyError, OSError, ValueError):
            current_hash = None
        request_hash = request.get('workflow_hash')
        workflow_changed = bool(current_hash and request_hash and not matches_workflow(
            {'request':request,'data':{'workflow_binding':item.get('workflow_binding',{})}},current_hash))
        if workflow_changed:
            flags.append('workflow changed: rebind or rerun')
        round_parts = []
        if request.get('inputs', {}).get('note_round') is not None:
            round_parts.append('note_round=' + str(request['inputs']['note_round']))
        if request.get('inputs', {}).get('submission_round') is not None:
            round_parts.append('submission_round=' + str(request['inputs']['submission_round']))
        packet = result.get('packet') if isinstance(result.get('packet'), dict) else {}
        attachment_value = packet.get('attachments') if isinstance(packet.get('attachments'), list) else result.get('artifacts', [])
        item_result = {
            'task_id': binding.get('task_id') or request.get('id') or item.get('task_id', ''),
            'kind': kind,
            'counterpart': names(request, result),
            'round': ', '.join(round_parts) or '—',
            'outcome': result.get('outcome', '—'),
            'headline': headline,
            'feedback': feedback,
            'risk_flags': flags,
            'attachments': len(attachment_value or []),
            'workflow_changed': workflow_changed,
            'revision': binding.get('task_revision', item.get('revision', '—')),
        }
        item_result['_risk'] = len(flags)
        items.append(item_result)
    items.sort(key=lambda value: (-value.pop('_risk'), value['task_id']))
    lines = []
    for item in items:
        flags = '; '.join(item['risk_flags']) or 'none'
        lines.append('{} | {} | {} | {} | {} | {} | risks: {} | attachments: {} | revision: {}'.format(
            item['task_id'], item['kind'], item['counterpart'], item['round'], item['outcome'],
            item['feedback'], flags, item['attachments'], item['revision']))
        lines.append('  ↳ ' + item['headline'])
    return {'items': items, 'lines': lines}


@contextmanager
def finished(tick,name):
    previous=tick.current
    tick.current=name
    try:yield
    finally:
        tick.current=previous
        tick.finished.add(name)


def _record_connector_errors(ledger):
    db=ledger.tasks.db;value=canonical(ledger.connector_errors)
    old=db.execute("SELECT payload FROM pipeline_state WHERE key='connector_errors'").fetchone()
    if not old or old[0]!=value:
        db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',('connector_errors',value))


def run_tick(ledger,config,folder,tick,oracle_fetcher=None):
    ingest_errors = []
    work_started = False
    try:
        tick.check_work()
        work_started = True
        _work_phases(ledger, config, folder, tick, oracle_fetcher, ingest_errors)
    except SaveReserveReached:
        # Only a save-only tick with no new errors keeps the previous diagnostics.
        if work_started or ledger.connector_errors:
            _record_connector_errors(ledger)
    return ingest_errors, ledger.connector_errors


def _work_phases(ledger,config,folder,tick,oracle_fetcher,ingest_errors):
    from .independent_review import advance as review_independently, enabled as hosted_review_enabled
    from .draft_status import refresh as refresh_draft_status
    from .mailbox import configured, intake, _adapter_method
    from .pipeline import reconcile
    from .automation import migrate_home_recipients, reconcile as continue_work
    from .delivery import advance as deliver
    from .sent_events import advance as record_sent
    from .mathesis_delivery import advance as deliver_mathesis
    from .publication import advance as publish_notes
    from .formalization_requests import advance as file_formalization
    from .prior_work_issues import advance as file_prior_work
    from . import reply_holding
    connector_errors=ledger.connector_errors;mailbox=None;oracle_capacity=None;sent_messages=[]
    # Ingest remains first so fresh reviews/decisions precede every dependent
    # effect. Rotate the remaining passes, without changing their own gates.
    review_stage = hosted_review_enabled(config) or ledger.tasks.db.execute("""
        SELECT 1 FROM tasks WHERE json_extract(data, '$.hosted_review.create_key') IS NOT NULL
        AND coalesce(json_extract(data, '$.hosted_review.cleanup_complete'), 0) != 1 LIMIT 1
        """).fetchone() is not None
    stages=tick.order(['advance','automation','delivery','sent-events','mathesis',
                       'formalization-requests','prior-work-issues','maintenance']
                      + (['independent-review'] if review_stage else []))
    if review_stage:
        tick.reserve('independent-review', 30, dedicated=True)
    tick.reserve('reply-holding', 10, dedicated=True, hold=False)
    # Pool health, result collection, repair turns and admissions live in
    # advance. Mailbox intake alone took ~300 s on 2026-11-08 and advance then
    # never reached repairs or queued work, so its slice is reserved on every
    # tick, whatever the rotation. Deferred intake units resume next tick.
    budget=tick.deadline-tick.started
    from .delivery import sendable_backlog
    tick.check_work()
    awaiting_mailbox=sendable_backlog(ledger.tasks, config, ROOT)
    for stage,seconds in stage_reserves(budget,awaiting_mailbox=awaiting_mailbox).items():
        # Sent Items recording is cheap but ran 0 pages per tick once setup and
        # the other reserves exceeded the budget; give it a floor (2026-11-15).
        # Delivery needs one too: when the rotation puts it before advance and
        # mathesis, their held reserves (~390 s) leave it no shared time once
        # setup has used ~150 s, and reviewed letters waited with 0 delivery
        # units on every tick (2026-12-05, after ingest gained its floor).
        tick.reserve(stage,seconds,floor=stage in {'sent-events','delivery'},
                     dedicated=stage in {'mailbox-intake','pipeline'},
                     hold=stage!='pipeline')
    if not config['paused'] and ledger.tasks.db.execute("""
            SELECT 1 FROM tasks WHERE state='owner-draft'
            AND json_extract(data, '$.draft_receipt.remote_id') IS NOT NULL LIMIT 1
            """).fetchone():
        tick.reserve('owner-drafts', min(10, 0.02*budget), floor=True)
    if not config['paused'] and config.get('automation',{}).get('enabled'):
        # In-flight CMA work can finish well past the shared deadline.
        tick.reserve('automation',min(15,0.05*budget),dedicated=True)
    # Ingest keeps a floor: the stage reserves can exceed the whole budget.
    tick.reserve('ingest',ingest_reserve(budget),floor=True)
    # Signed draft closures need the same read adapter as intake and delivery.
    tick.check_work()
    try:
        mailbox=configured(config,ROOT)
    except Exception as exc:
        connector_errors.append({'connector':'mailbox','error':type(exc).__name__+': '+str(exc)[:300]})
    with phase(ledger,'ingest'),finished(tick,'ingest'):
        ingest_errors.extend(ledger.ingest(os.environ.get('OUTREACH_REVIEW_KEY'),mailbox=mailbox,config=config))
        tick.check_work()
        migrate_workflows(ledger.tasks)
        migrate_home_recipients(ledger.tasks,config)
        ledger.save(force=True)  # Compatibility must survive before dependent effects.
    with phase(ledger,'oracle-capacity'):
        with unit(ledger,'setup','oracle-capacity') as ready:
            if ready:oracle_capacity=refresh_oracle_capacity(ledger,oracle_fetcher)
    tick.check_work()
    revision=source_head(ENGINE_ROOT)
    # Clear mailbox deferrals recorded before intake had its own lane.
    setup_pending=tick.pending.get('setup',[])
    if 'mailbox' in setup_pending:setup_pending.remove('mailbox')
    from .location import paper_held_mode
    reply_budget = None
    def reply_arrivals():
        return ledger.tasks.db.execute("SELECT count(*) FROM tasks WHERE kind='reply'").fetchone()[0]
    if paper_held_mode(config) == 'thread-reply':
        initial_replies = reply_arrivals()
        reply_budget = config.get('automation', {}).get('max_new_tasks_per_tick', 4)
    with phase(ledger,'mailbox-intake'),finished(tick,'mailbox-intake'):
        if mailbox is not None:
            with unit(ledger,'mailbox-intake','mailbox') as ready:
                if ready:
                    try:
                        intake(ledger,config,ROOT,mailbox,revision=revision,
                               observe=lambda messages, **evidence: reply_holding.observe(ledger,messages,config,**evidence))
                    except Exception as exc:
                        connector_errors.append({'connector':'mailbox','error':type(exc).__name__+': '+str(exc)[:300]})
    with phase(ledger,'reply-holding'),finished(tick,'reply-holding'):
        snapshot = _adapter_method(mailbox, 'sent_snapshot') if mailbox is not None else None
        reply_holding.isolate(ledger,reply_holding.reconcile,ledger,config,ROOT,revision=revision,
                              sent=snapshot or ())
    tick.check_work()
    # Clear a pipeline deferral recorded before reconciliation had its own slice.
    setup_pending=tick.pending.get('setup',[])
    if 'pipeline' in setup_pending:setup_pending.remove('pipeline')
    from .note_chain import advance as advance_note_chain
    advance_note_chain(ledger,config,ROOT,folder)
    with phase(ledger,'pipeline'),finished(tick,'pipeline'):
        with unit(ledger,'pipeline','reconcile') as ready:
            if ready:
                reconcile(ledger,config,ROOT,revision=revision)
    if reply_budget is not None:
        reply_budget = max(0, reply_budget - (reply_arrivals() - initial_replies))
    _record_connector_errors(ledger)
    # Request stop/delete without waiting (~25 s per retirement at 5 s);
    # later ticks observe the transition and confirm deletion.
    tick.check_work()
    cma=CMA();cma.retire_wait=0
    for name in stages:
        with phase(ledger,name),finished(tick,name):
            if name=='advance':
                try:advance(ledger,cma,config,folder,revision=revision,mailbox=mailbox,
                            oracle_capacity=oracle_capacity,
                            **({'reply_budget': reply_budget} if reply_budget is not None else {}))
                finally:
                    tick.report('firstcontact-history')
                    for timing in ('provision-checkpoint','provision-create','provision-operation',
                                   'provision-prompt','admit-checkpoint','admit-receipt'):
                        if timing in tick.timings:tick.report(timing)
            elif name=='independent-review':
                from .author_contacts import advance as register_reviewed_authors
                for stage, action in (
                        ('independent-review', lambda: review_independently(ledger,cma,config,folder)),
                        ('author-registration', lambda: register_reviewed_authors(
                            ledger,config,ROOT,os.environ.get('OUTREACH_REVIEW_KEY')))):
                    with unit(ledger,'independent-review',stage) as ready:
                        if not ready:continue
                        try:action()
                        except Exception as exc:
                            connector_errors.append({'connector':stage, 'phase':'needs_attention',
                                                     'error':type(exc).__name__+': '+str(exc)[:300]})
            elif name=='automation':continue_work(ledger,config,ROOT,revision=revision)
            elif name=='delivery':
                deliver(ledger,config,ROOT,mailbox)
            elif name=='sent-events':
                def observed_sent(messages):
                    sent_messages.extend(messages)
                    reply_holding.observe(ledger,messages,config)
                sent_status=record_sent(ledger,config,ROOT,mailbox,observe=observed_sent)
                if sent_status.get('status')=='error':
                    connector_errors.append({'connector':'sent-events','error':sent_status['error']})
            elif name=='mathesis':
                # Existing deliveries go first: publication used ~170 s per
                # tick on 2026-11-22/23 and every ready delivery after it was
                # deferred for hours. The second pass runs where delivery ran
                # before: it sends what publication selected this tick and
                # owns the legacy migration. Both share deliveries_per_tick.
                delivered=set()
                with phase(ledger,'mathesis-delivery'):
                    deliver_mathesis(ledger,config,ROOT,folder,attempted=delivered)
                tick.check_work()
                publish_notes(ledger,config,ROOT,folder)
                with phase(ledger,'mathesis-delivery'):
                    deliver_mathesis(ledger,config,ROOT,folder,attempted=delivered,again=True)
            elif name=='formalization-requests':
                file_formalization(ledger,config)
            elif name=='prior-work-issues':
                file_prior_work(ledger,config,ROOT)
            else:
                with unit(ledger,'maintenance','snapshot-prune') as ready:
                    if ready:
                        ledger.save(force=True)  # Preserve the current snapshot before pruning.
                        tick.check_work()
                        # Only optional maintenance observes the deadline. Pruning
                        # required by save() at the asset limit belongs to that
                        # checkpoint and must finish even after exhaustion.
                        ledger.releases.tick=tick
                        try:ledger.releases.prune_snapshots(SNAPSHOTS_KEPT,{ledger.current})
                        except Exception as exc:
                            connector_errors.append({'connector':'snapshot-prune','error':str(exc)[:300]})
                        finally:ledger.releases.tick=None
                if hasattr(ledger.releases,'prune_ingested'):
                    tick.check_work()
                    ledger.releases.tick=tick
                    try:ledger.releases.prune_ingested(ledger.ingestion_receipts())
                    except Exception as exc:
                        connector_errors.append({'connector':'input-prune','error':str(exc)[:300]})
                    finally:ledger.releases.tick=None
    with phase(ledger,'owner-drafts'),finished(tick,'owner-drafts'):
        draft_error=refresh_draft_status(ledger,config,mailbox,sent_messages)
        if draft_error:
            connector_errors.append({'connector':'owner-drafts','error':draft_error})
    _record_connector_errors(ledger)


def _tick_result(ledger, config, folder, tick):
    def summary():
        result = status_summary(ledger.tasks, config, ingest_errors, connector_errors)
        result['retire_deferred'] = len(tick.retire_deferred)
        return result

    try:
        tick.bind(ledger)
        ingest_errors, connector_errors = run_tick(ledger, config, folder, tick)
        if tick.save_deadline is None:
            return summary()  # Preserve the original ordering without a job clock.
    finally:
        # Always flush progress, including on a phase or accounting error.
        try:
            with tick.phase('final-save'):
                try:
                    tick.finish()
                finally:
                    ledger.save(force=True, final=True)
        finally:
            tick.report('snapshot-full')
            tick.report('snapshot-journal')
    # The read-only status scan can take time on a large ledger.
    return summary()


def status_summary(tasks,config,ingest_errors=None,connector_errors=None):
    """Bounded operator view shared by tick and status --compact."""
    from .pipeline import status as pipeline_status
    from .reply_holding import counts as holding_counts
    from .note_chain import refusal_counts as note_chain_refusals
    from .engagements import health_fields as engagement_health
    from .sandbox_pool import summary as pool_summary
    rows=tasks.lane_rows()
    counts=tasks.counts()
    stored=tasks.db.execute("SELECT payload FROM pipeline_state WHERE key='connector_errors'").fetchone()
    pool_checks=tasks.db.execute("SELECT payload FROM pipeline_state WHERE key='sandbox_pool_operator_checks'").fetchone()
    task_checks=[]
    for record in tasks.db.execute("SELECT id,json_extract(data,'$.cleanup.operator_check') AS operator_check "
                                   "FROM tasks WHERE json_type(data,'$.cleanup.operator_check')='object'"):
        task_checks.append({'task_id':record['id'],'check':json.loads(record['operator_check'])})
    rejected=ingest_rejections(tasks)
    return {'schema_version':1,'paused':config['paused'],
            **engagement_health(ROOT,tasks.clock()),
            'reply_holding':holding_counts(tasks),
            'note_chain_refusals':note_chain_refusals(tasks),
            'counts':counts,'counts_by_kind':tasks.counts('kind'),
            'lanes':lane_summary(rows,config,linked_contacts(rows,ROOT,config)),
            'sandbox_pool':pool_summary(tasks,config=config),
            'pipeline':pipeline_status(tasks,ROOT,config,compact=True),
            **owner_question_health(tasks),
            'errors':{'failed':counts.get('failed',0),'held':counts.get('held',0),
                      'ingest_rejected':len(given_up_digests(rejected))},
            'admission_errors':ingest_errors if ingest_errors is not None else [
                {'digest':sha,**entry} for sha,entry in rejected.items()],
            'connector_errors':connector_errors if connector_errors is not None else
                (json.loads(stored[0]) if stored else []),
            'sandbox_pool_operator_checks':json.loads(pool_checks[0]) if pool_checks else [],
            'task_cleanup_operator_checks':task_checks}


def owner_question_health(tasks):
    cutoff = tasks.clock() - 2 * 86400
    return {'open_owner_questions_over_2_days': sum(count for _, opened, count in tasks.owner_questions()
                                                   if opened is not None and opened < cutoff)}


def _main(argv=None):
    from .automation import submission_rounds
    from .operator_snapshot import read as operator_ledger
    parser=argparse.ArgumentParser(description=__doc__,
        epilog='Inspect a snapshot with source-reconciliation --dry-run --ledger SNAPSHOT.')
    parser.add_argument('--output',type=Path)
    commands=parser.add_subparsers(dest='action',required=True)
    commands.add_parser('doctor')
    p=commands.add_parser('status');p.add_argument('--compact',action='store_true',
                                                help='Aggregate status without loading task payloads')
    commands.add_parser('reviews');commands.add_parser('work');commands.add_parser('tick')
    commands.add_parser('owner-draft-recovery', help='Read-only eligible held owner replies; no Graph reads or writes')
    p=commands.add_parser('no-reply-restages', help='Count unresolved stage-thread replies on a ledger copy')
    p.add_argument('--ledger', type=Path, required=True)
    p=commands.add_parser('recover-uplifts', help='Count short-note recovery outcomes on a read-only ledger copy')
    p.add_argument('--dry-run', action='store_true', required=True)
    p.add_argument('--ledger', type=Path, required=True)
    p=commands.add_parser('recover-legacy-pins', help='Count legacy short-note source pins on a read-only ledger copy')
    p.add_argument('--dry-run', action='store_true', required=True)
    p.add_argument('--ledger', type=Path, required=True)
    p=commands.add_parser('review-digest',
                          description='Review inventory. A PASS on an awaiting reply or first contact may include a signed edited_body.')
    p.add_argument('--work',type=Path,required=True);p.add_argument('--format',choices=['text','json'],default='text')
    p=commands.add_parser('file-formalization-requests');p.add_argument('--work',type=Path,required=True)
    p.add_argument('--dry-run',action='store_true')
    p=commands.add_parser('file-prior-work-issues');p.add_argument('--work',type=Path,required=True)
    p.add_argument('--dry-run',action='store_true')
    p.add_argument('--evidence-dir',type=Path)
    p=commands.add_parser('exceptions');p.add_argument('--work',type=Path);p.add_argument('--format',choices=['json','text'],default='json')
    p=commands.add_parser('todo');p.add_argument('--work',type=Path,required=True);p.add_argument('--format',choices=['md','json'],default='md')
    commands.add_parser('mathesis-test')
    p=commands.add_parser('requeue-large');p.add_argument('--task',required=True)
    p=commands.add_parser('requeue-failed');p.add_argument('--task',required=True,action='append');p.add_argument('--reason',required=True)
    p=commands.add_parser('requeue-held-staging');p.add_argument('--task',required=True);p.add_argument('--reason',required=True)
    p=commands.add_parser('shortnote-reopen');p.add_argument('--task',required=True);p.add_argument('--reason',required=True)
    p=commands.add_parser('owner-draft-close');p.add_argument('--task',required=True)
    p.add_argument('--superseded-by',required=True);p.add_argument('--reason',required=True)
    p=commands.add_parser('firstcontact-rederive');p.add_argument('task');p.add_argument('--reason',required=True)
    p=commands.add_parser('pool-adopt');p.add_argument('--sandbox',required=True);p.add_argument('--workspace',required=True)
    p.add_argument('--group',required=True);p.add_argument('--reason',required=True)
    p=commands.add_parser('pool-clear-check');p.add_argument('--sandbox',required=True);p.add_argument('--reason',required=True)
    p=commands.add_parser('task-clear-check');p.add_argument('--task',required=True);p.add_argument('--reason',required=True)
    p=commands.add_parser('independent-review-reset');p.add_argument('--task',required=True);p.add_argument('--reason',required=True)
    p=commands.add_parser('send-journal-resolve');p.add_argument('--quarantine',required=True)
    scope=p.add_mutually_exclusive_group(required=True)
    scope.add_argument('--task',action='append');scope.add_argument('--all-mail-tasks',action='store_true')
    p.add_argument('--reason',required=True)
    p=commands.add_parser('enqueue');p.add_argument('request',type=Path)
    p=commands.add_parser('review');p.add_argument('envelope',type=Path)
    p=commands.add_parser('decision');p.add_argument('envelope',type=Path)
    p=commands.add_parser('sign-review');p.add_argument('envelope',type=Path);p.add_argument('--kind',choices=sorted(KINDS))
    p=commands.add_parser('rebind-stale');p.add_argument('--work',type=Path,required=True)
    p.add_argument('--reason',required=True);p.add_argument('--dry-run',action='store_true')
    p=commands.add_parser('stage-draft-revision');p.add_argument('--task',required=True)
    p.add_argument('--packet',type=Path,required=True);p.add_argument('--reason',required=True)
    p=commands.add_parser('plan');p.add_argument('kind',choices=sorted(KINDS));p.add_argument('--id',required=True);p.add_argument('--owner',required=True);p.add_argument('--inputs',type=Path,required=True)
    p=commands.add_parser('stage-submission');p.add_argument('--paper',required=True);p.add_argument('--file',action='append',required=True)
    p.add_argument('--round',choices=submission_rounds(),default='improve')
    p=commands.add_parser('request-submission-review');p.add_argument('--paper',required=True)
    p=commands.add_parser('stage-thread');p.add_argument('--thread',required=True);p.add_argument('--kind',choices=['reply','research'],default='reply');p.add_argument('--instructions',default='')
    p=commands.add_parser('stage-inbound');p.add_argument('--message-id',required=True);p.add_argument('--owner');p.add_argument('--instructions',default='')
    p=commands.add_parser('stage-mathesis');p.add_argument('--task',required=True);p.add_argument('--directory',type=Path,required=True);p.add_argument('--decisions',type=Path,required=True)
    args=parser.parse_args(argv);tick=Tick() if args.action=='tick' else None
    if args.action == 'no-reply-restages':
        from .owner_drafts import native
        if args.output:
            parser.error(args.action + ' writes only to stdout')
        try:
            counts = native('restage-counts', args.ledger)
        except (OSError, subprocess.SubprocessError, ValueError):
            print('Restage counts unavailable. Check the standalone snapshot and release helper.', file=sys.stderr)
            return 1
        print(canonical(counts))
        return
    if args.action in ('recover-uplifts', 'recover-legacy-pins'):
        if args.output:
            parser.error(args.action + ' writes only to stdout')
        try:
            result = (recover_uplifts_dry_run(args.ledger) if args.action == 'recover-uplifts'
                      else recover_legacy_pins_dry_run(args.ledger))
        except Exception:
            # SQLite, policy and helper diagnostics can contain private inputs.
            label = 'Uplift' if args.action == 'recover-uplifts' else 'Legacy source pin'
            print(label + ' dry run failed. Check the ledger copy, workflow checkout and release binary.', file=sys.stderr)
            return 1
        print(json.dumps(result, sort_keys=True))
        return
    config=load_config(ROOT)
    validate_lanes(config)
    releases=Releases();result=None
    with tempfile.TemporaryDirectory() as folder:
        if args.action=='requeue-large':
            ledger=operator_ledger(releases,folder,lambda tasks:
                require(tasks.get(args.task)['state']=='failed','Task is not failed'))
            try:
                row=ledger.tasks.get(args.task)
                # The failed revision makes a later requeue of the same task a new event.
                result=stage({'task_id':row['id'],'request_hash':row['request_hash'],
                              'failed_revision':row['revision']},'prompt-requeue',releases,folder)
            finally:ledger.tasks.close()
        elif args.action=='requeue-failed':
            require(args.reason.strip(),'Recovery request needs a reason')
            task_ids=list(dict.fromkeys(args.task))
            # Preserve single-target committed-snapshot fallback. Batches bind
            # every revision to one read, even when some tasks are ineligible.
            probe=(lambda tasks:require(tasks.get(task_ids[0])['state']=='failed','Task is not failed'))
            ledger=operator_ledger(releases,folder,probe if len(task_ids)==1 else None)
            try:
                staged=[];skipped=[];failed=[];secret=None
                snapshot='committed snapshot' if ledger.operator_committed else 'latest ledger'
                for task_id in task_ids:
                    try:row=ledger.tasks.get(task_id)
                    except ValueError:
                        skipped.append({'task_id':task_id,'state':'unknown','reason':f'Task missing from the {snapshot}'})
                        continue
                    if row['state']!='failed':
                        skipped.append({'task_id':task_id,'state':row['state'],
                                        'reason':f'Task not failed in the {snapshot}'})
                        continue
                    envelope={'schema_version':1,'task_id':row['id'],'request_hash':row['request_hash'],
                              'failed_revision':row['revision'],'reason':args.reason}
                    if secret is None:secret=review_key()
                    envelope['signature']=hmac.new(secret.encode(),canonical(envelope).encode(),hashlib.sha256).hexdigest()
                    try:receipt=stage(envelope,'failed-requeue',releases,folder)
                    except Exception as exc:
                        failed.append({'task_id':task_id,'error':type(exc).__name__})
                        continue
                    staged.append({'task_id':task_id,**receipt})
                result=receipt if len(task_ids)==1 and staged else {'staged':staged,'skipped':skipped,'failed':failed}
            finally:ledger.tasks.close()
        elif args.action=='requeue-held-staging':
            require(args.reason.strip(), 'Recovery request needs a reason')
            secret = review_key()
            def target(tasks):
                row = tasks.get(args.task)
                value = sign_review({'schema_version': 1, 'action': args.action, 'task_id': row['id'],
                                     'revision': row['revision'], 'request_hash': row['request_hash'],
                                     'result_hash': digest(row['data'].get('result')), 'reason': args.reason}, secret)
                staging_requeue_plan(tasks, row, value, secret)
                return value
            ledger = operator_ledger(releases, folder, target)
            try:
                result = stage(target(ledger.tasks), 'staging-requeue', releases, folder)
            finally:
                ledger.tasks.close()
        elif args.action=='shortnote-reopen':
            from . import shortnote_reopen
            shortnote_reopen.native('reason', reason=args.reason)
            ledger=operator_ledger(releases,folder,lambda tasks:
                shortnote_reopen.native('target', row=tasks.get(args.task),
                                        max_revisions=shortnote_reopen.configured_limit(config)))
            try:
                row=ledger.tasks.get(args.task)
                envelope={'schema_version':1, 'action':args.action, 'task_id':row['id'],
                          'request_hash':row['request_hash'], 'revision':row['revision'],
                          'result_hash':digest(row['data'].get('result')), 'reason':args.reason}
                secret=review_key()
                value=sign_review(envelope,secret)
                preview=shortnote_reopen.preflight(ledger,value,secret,config=config)['writer_reason']
                result={**stage(value,args.action,releases,folder), 'writer_reason':preview}
            finally:ledger.tasks.close()
        elif args.action=='owner-draft-close':
            require(args.reason.strip(),'Owner-draft close needs a reason')
            require(args.superseded_by.strip(),'Missing Sent Internet Message-ID')
            ledger=operator_ledger(releases,folder,lambda tasks:
                require(tasks.get(args.task)['state']=='owner-draft','Task is not an owner draft'))
            try:
                row=ledger.tasks.get(args.task)
                require(row['state']=='owner-draft','Task is not an owner draft')
                envelope={'schema_version':1,'task_id':row['id'],'request_hash':row['request_hash'],
                          'revision':row['revision'],'superseded_by':args.superseded_by,'reason':args.reason}
                result=stage(sign_review(envelope,review_key()),'owner-draft-close',releases,folder)
            finally:ledger.tasks.close()
        elif args.action=='firstcontact-rederive':
            require(args.reason.strip(),'First-contact rederive needs a reason')
            def target(tasks):
                row=tasks.get(args.task)
                require(row['kind']=='firstcontact' and row['state']=='held' and
                        row['request']['inputs'].get('pipeline', {}).get('recipient_group'),
                        'Expected a held grouped first-contact task')
                require(not any(k in row['data'] for k in ('draft_intent', 'draft_receipt', 'sent_receipt',
                                                           'send_journal_quarantine', 'send_journal_retired'))
                        and row['data'].get('hold_kind') != 'send-journal'
                        and not _firstcontact_send_possible(tasks, row['id']),
                        'First-contact task already has mailbox effects')
                return row
            ledger=operator_ledger(releases,folder,target)
            try:
                row=target(ledger.tasks)
                envelope={'schema_version':1,'action':args.action,'task_id':row['id'],'request_hash':row['request_hash'],
                          'revision':row['revision'],'reason':args.reason}
                result=stage(sign_review(envelope,review_key()),args.action,releases,folder)
            finally:ledger.tasks.close()
        elif args.action=='pool-adopt':
            require(args.reason.strip(),'Pool adoption needs a reason')
            envelope={'schema_version':1,'sandbox_id':args.sandbox,'workspace_id':args.workspace,
                      'group':args.group,'reason':args.reason}
            secret=review_key()
            envelope['signature']=hmac.new(secret.encode(),canonical(envelope).encode(),hashlib.sha256).hexdigest()
            result=stage(envelope,'pool-adopt',releases,folder)
        elif args.action in {'pool-clear-check','task-clear-check','independent-review-reset'}:
            require(args.reason.strip(),'Cleanup acknowledgement needs a reason')
            def probe(tasks):
                if args.action=='pool-clear-check':
                    cleanup_check_binding(tasks,sandbox_id=args.sandbox)
                elif args.action=='task-clear-check':
                    cleanup_check_binding(tasks,task_id=args.task)
                else:
                    from .independent_review import reset_binding
                    reset_binding(tasks,args.task)
            ledger=operator_ledger(releases,folder,probe)
            envelope={'schema_version':1,'reason':args.reason}
            try:
                if args.action=='pool-clear-check':
                    envelope['sandbox_id']=args.sandbox;prefix='pool-clear-check'
                    envelope.update(cleanup_check_binding(ledger.tasks,sandbox_id=args.sandbox))
                elif args.action=='task-clear-check':
                    envelope['task_id']=args.task;prefix='task-clear-check'
                    envelope.update(cleanup_check_binding(ledger.tasks,task_id=args.task))
                else:
                    from .independent_review import reset_binding
                    envelope['task_id']=args.task;prefix='independent-review-reset'
                    envelope.update(reset_binding(ledger.tasks,args.task))
            finally:ledger.tasks.close()
            secret=review_key()
            envelope['signature']=hmac.new(secret.encode(),canonical(envelope).encode(),hashlib.sha256).hexdigest()
            result=stage(envelope,prefix,releases,folder)
        elif args.action=='send-journal-resolve':
            from .send_journal import entries, native
            from .scenario_contract import dump
            require(args.reason.strip(),'Journal resolution needs a reason')
            def probe(tasks):
                record=tasks.db.execute('SELECT payload FROM pipeline_state WHERE key=?',
                                        (args.quarantine,)).fetchone()
                require(record is not None,'No active journal quarantine')
                if not args.all_mail_tasks:
                    affected=native('resolution-scope',entry=json.loads(record[0]),tables=dump(tasks))
                    require(sorted(set(args.task))==affected,'Journal resolution scope requires a newer snapshot')
            ledger=operator_ledger(releases,folder,probe)
            try:
                entry=dict(entries(ledger)).get(args.quarantine)
                require(args.quarantine.startswith('send-journal-quarantine:') and entry is not None,
                        'No active journal quarantine')
                affected=native('resolution-scope',entry=entry,tables=dump(ledger.tasks))
                require(args.all_mail_tasks or sorted(set(args.task))==affected,
                        'Journal resolution must retire every possibly affected mail identity; use --all-mail-tasks for an unidentified receipt')
                envelope={'schema_version':2,'key':args.quarantine,'entry_hash':digest(entry),
                          'task_ids':affected,'reason':args.reason}
            finally:ledger.tasks.close()
            secret=review_key()
            envelope['signature']=hmac.new(secret.encode(),canonical(envelope).encode(),hashlib.sha256).hexdigest()
            result=stage(envelope,'journal-resolution',releases,folder)
        elif args.action=='todo':
            from .owner_todo import owner_todo, render_markdown
            value=owner_todo(json.loads(args.work.read_text()),ROOT)
            result=value if args.format=='json' else render_markdown(value)
        elif args.action=='exceptions':
            from .exceptions import inventory, render
            if args.work:
                snapshot=json.loads(args.work.read_text())
            else:
                ledger=operator_ledger(releases,folder)
                try:snapshot={'tasks':ledger.tasks.all(), 'send_journal_quarantines':[json.loads(r[0])
                    for r in ledger.tasks.db.execute("SELECT payload FROM pipeline_state WHERE key LIKE 'send-journal-quarantine:%' ORDER BY key")]}
                finally:ledger.tasks.close()
            result=render(inventory(snapshot,ROOT),args.format)
        elif args.action=='review-digest':
            value=review_digest(json.loads(args.work.read_text()), ROOT)
            result=value if args.format=='json' else '\n'.join(value['lines']) + ('\n' if value['lines'] else '')
        elif args.action=='file-formalization-requests':
            from .formalization_requests import backfill_plan, backfill_envelope
            plan=backfill_plan(json.loads(args.work.read_text()))
            result={'notes':plan,'dry_run':args.dry_run}
            if plan and not args.dry_run:
                result['staged']=stage(backfill_envelope(plan,review_key()),BACKFILL_PREFIX,releases,folder)
        elif args.action=='file-prior-work-issues':
            from .prior_work_issues import BACKFILL_REQUIRED, envelope, plan
            result=plan(json.loads(args.work.read_text()),ROOT,args.evidence_dir)
            result['dry_run']=args.dry_run
            selection=[note for note in result['needs_evidence'] if note['reason']==BACKFILL_REQUIRED]
            selection.extend(note for note in result['notes'] if note.get('requires_backfill'))
            if selection and not args.dry_run:
                result['staged']=stage(envelope(selection,review_key()),PRIOR_WORK_BACKFILL,releases,folder)
        elif args.action=='mathesis-test':
            from .mathesis_acceptance import run
            result=run(config,folder)
        elif args.action=='stage-mathesis':
            from .mathesis_delivery import select, reviewed
            from .correspondence import delivery_problem_ids
            decisions=json.loads(args.decisions.read_text());secret=review_key()
            manifest=(args.directory/'handoff.json').read_bytes()
            manifest_sha=hashlib.sha256(manifest).hexdigest()
            def probe(tasks):
                row=tasks.get(args.task)
                require(row['state'] in {'approved','handoff-ready'},'Task is not ready')
                result=reviewed(row)
                require(any(a['name']=='handoff.json' and a['role']=='handoff'
                            and a['bytes']==len(manifest) and a['sha256']==manifest_sha
                            for a in result['artifacts']),
                        'Selected handoff requires a newer snapshot')
            ledger=operator_ledger(releases,folder,probe)
            try:
                row=ledger.tasks.get(args.task)
                note_revisions.gate(row, ledger.tasks)
                note_closure.source_gate(row['request'],ledger.tasks,row['data'].get('result'))
                value=select(row,args.directory,decisions,secret)
                note_revisions.gate(row, ledger.tasks, delivery_problem_ids(value['metadata']))
                result=stage(value,'mathesis',releases,folder)
            finally:ledger.tasks.close()
        elif args.action=='stage-submission':
            from .automation import stage_submission
            result=stage_submission(args.paper,args.file,ROOT,releases,folder,submission_round=args.round)
        elif args.action=='request-submission-review':
            ledger=operator_ledger(releases,folder,lambda tasks: tasks.submission_review_task(args.paper))
            try:
                row=ledger.tasks.submission_review_task(args.paper)
                envelope={'schema_version':1,'paper_id':args.paper,'task_id':row['id'],
                          'result_hash':digest(row['data']['result'])}
                secret=review_key()
                envelope['signature']=hmac.new(secret.encode(),canonical(envelope).encode(),hashlib.sha256).hexdigest()
                result=stage(envelope,'submission-review',releases,folder)
            finally:ledger.tasks.close()
        elif args.action=='stage-draft-revision':
            from .queue import validate_packet
            def probe(tasks):
                row=tasks.get(args.task)
                require(row['state']=='owner-draft','Task is not an owner draft')
                packet=row['data'].get('packet_override') or row['data'].get('result',{}).get('packet')
                receipt=row['data'].get('draft_receipt') or {}
                require(isinstance(packet,dict) and receipt.get('remote_id')
                        and receipt.get('content_hash')==digest(packet),
                        'Owner draft receipt requires a newer snapshot')
            ledger=operator_ledger(releases,folder,probe)
            try:
                row=ledger.tasks.get(args.task)
                require(row['state']=='owner-draft','Draft revision requires an owner-draft task')
                data=row['data'];old_packet=data.get('packet_override') or data.get('result',{}).get('packet')
                receipt=data.get('draft_receipt') or {}
                require(isinstance(old_packet,dict) and isinstance(receipt,dict),
                        'Owner draft has no reviewed packet or receipt')
                old_hash=receipt.get('content_hash')
                require(isinstance(old_hash,str) and old_hash==digest(old_packet),
                        'Owner draft receipt does not match its reviewed packet')
                require(isinstance(receipt.get('remote_id'), str) and receipt['remote_id'].strip(),
                        'Owner draft receipt has no remote ID')
                require(args.reason.strip(), 'Draft revision needs a reason')
                new_packet=json.loads(args.packet.read_text())
                validate_packet(new_packet)
                immutable=set(old_packet)-{'body','attachments'}
                require(all(new_packet.get(key)==old_packet.get(key) for key in immutable),
                        'Draft revision may change only body and attachments')
                require(set(new_packet)==set(old_packet),
                        'Draft revision may change only body and attachments')
                envelope={'schema_version':1,'task_id':args.task,
                          'old_packet_hash':old_hash,'new_packet_hash':digest(new_packet),
                          'reason':args.reason,'packet':new_packet}
                secret=review_key()
                envelope['signature']=hmac.new(secret.encode(),canonical(envelope).encode(),hashlib.sha256).hexdigest()
                result=stage(envelope,'draft-revision',releases,folder)
            finally:ledger.tasks.close()
        elif args.action=='stage-thread':
            from .thread_staging import stage_thread
            result=stage_thread(args.thread,args.kind,args.instructions,ROOT,releases,folder)
        elif args.action=='stage-inbound':
            from .thread_staging import stage_inbound
            result=stage_inbound(args.message_id,args.owner,args.instructions,ROOT,releases,folder)
        elif args.action=='plan':
            commit=source_head(ENGINE_ROOT)
            result={'schema_version':1,'id':args.id,'kind':args.kind,'owner':args.owner,
                    'inputs':json.loads(args.inputs.read_text()),
                    **request_binding(args.kind, commit, current_policy_revision())}
            validate_request(result)
            firstcontact_gate(result,ROOT)
        elif args.action=='sign-review':
            secret=review_key()
            result=sign_review(json.loads(args.envelope.read_text()),secret,args.kind)
        elif args.action=='rebind-stale':
            result=rebind_stale(json.loads(args.work.read_text()),args.reason,releases,folder,args.dry_run)
        elif args.action in {'enqueue','review','decision'}:
            value=json.loads((args.request if args.action=='enqueue' else args.envelope).read_text())
            if args.action=='enqueue':
                validate_request(value);verify_request_workflow(value);firstcontact_gate(value,ROOT)
            if args.action=='review':
                result=submit_review(value,releases,folder)
            else:
                result=stage(value,'request' if args.action=='enqueue' else args.action,releases,folder)
        elif args.action=='doctor':
            hosted_reviewer = config.get('independent_review',{}).get('enabled') is True
            try:review_key_configured=bool(review_key())
            except (OSError, ValueError):review_key_configured=False
            cma={'status':'unconfigured','reason':'Set a supported CMA_ACCESS_TOKEN in Actions; local discovery can use NyxID CLI'}
            if os.environ.get('CMA_ACCESS_TOKEN') or shutil.which('nyxid'):
                try:cma={'status':'reachable','capabilities':CMA().discover()}
                except Exception as exc:cma={'status':'unavailable','reason':type(exc).__name__+': '+str(exc)[:300]}
            result={'schema_version':1,'paused':config['paused'],'cma':cma,
                'mailbox':config.get('mailbox_adapter','unconfigured'),
                'reviewer':{'identity':'hosted-cma-review' if hosted_reviewer else 'local-claude-loop',
                            'model':config.get('independent_review',{}).get('profile',{}).get('model') if hosted_reviewer else None,
                            'hosted_enabled':hosted_reviewer},
                'review_key_configured':review_key_configured,
                'publication':'scripts/short_notes/service.py','control_release_exists':releases.release() is not None}
        else:
            if args.action=='tick':
                require(os.environ.get('GITHUB_ACTIONS')=='true','The live writer is the serialized GitHub Actions coordinator')
            with tick.phase('restore') if tick else phase(None,'restore'):
                if tick:releases.ensure()
                ledger=Ledger(releases,folder) if tick else operator_ledger(releases,folder)
            try:
                if tick:
                    result=_tick_result(ledger,config,folder,tick)
                elif args.action=='reviews':
                    result=ledger.tasks.reviews()
                elif args.action=='owner-draft-recovery':
                    from .owner_drafts import recovery_listing
                    result={'read_only':True,'coverage_checked':False,
                            **recovery_listing(ledger.tasks,config)}
                elif args.action=='work':
                    from .automation import work
                    result={'paused':config['paused'],'mailbox_adapter':config.get('mailbox_adapter'),
                            'automatic_mail_enabled':config.get('automation',{}).get('automatic_mail',False),
                            **work(ledger.tasks,ROOT,config)}
                elif getattr(args,'compact',False):
                    result=status_summary(ledger.tasks,config)
                else:
                    from .prior_work_issues import inventory_view as prior_work_view
                    rows=ledger.tasks.all()
                    from .note_chain import refusal_counts as note_chain_refusals
                    result={'schema_version':1,'paused':config['paused'],'tasks':rows,
                            'note_chain_refusals':note_chain_refusals(ledger.tasks),
                            'admission_errors':[],
                            'connector_errors':[],
                            **prior_work_view(ledger.tasks),
                            **owner_question_health(ledger.tasks),
                            'counts':ledger.tasks.counts()}
                    from .pipeline import status as pipeline_status
                    result['pipeline']=pipeline_status(ledger.tasks,ROOT,config)
                    migration=ledger.tasks.db.execute(
                        "SELECT payload FROM pipeline_state WHERE key='mathesis-legacy-migration'").fetchone()
                    result['mathesis_legacy_migration']=(json.loads(migration[0]) if migration else {
                        'pending':0, 'withdrawn':0, 'redelivered':0, 'skipped':0,
                        'skipped_reasons':{}})
                    result['lanes']=lane_summary(result['tasks'],config,linked_contacts(result['tasks'],ROOT,config))
                    from .sandbox_pool import summary as pool_summary
                    result['sandbox_pool']=pool_summary(ledger.tasks,rows,config)
                    checks=ledger.tasks.db.execute(
                        "SELECT payload FROM pipeline_state WHERE key='sandbox_pool_operator_checks'").fetchone()
                    result['sandbox_pool_operator_checks']=json.loads(checks[0]) if checks else []
                    result['task_cleanup_operator_checks']=[{'task_id':record['id'],
                        'check':json.loads(record['operator_check'])}
                        for record in ledger.tasks.db.execute(
                            "SELECT id,json_extract(data,'$.cleanup.operator_check') AS operator_check "
                            "FROM tasks WHERE json_type(data,'$.cleanup.operator_check')='object'")]
            finally:ledger.tasks.close()
    output=(result if isinstance(result, str) else json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    if args.output:args.output.parent.mkdir(parents=True,exist_ok=True);args.output.write_text(output)
    else:print(output,end='')
    if args.action=='requeue-failed' and (failed or not staged):
        raise SystemExit(1)
    if args.action=='doctor' and result['cma']['status']!='reachable':
        raise SystemExit(1)


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    if args[:1] == ['source-reconciliation']:
        from .source_notes import command
        return command(args[1:])
    from .run_log import public_run

    argv = list(argv if argv is not None else sys.argv[1:])
    if argv[:1] in (['recover-uplifts'], ['recover-legacy-pins'], ['no-reply-restages']):
        # This local inspection must never upload hosted run logs.
        return _main(argv)
    tick = 'tick' in argv
    return public_run(lambda: _main(argv), 'tick' if tick else 'control', tick=tick)


if __name__ == '__main__':
    raise SystemExit(main())
