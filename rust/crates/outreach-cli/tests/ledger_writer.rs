use outreach_canon::{Value, canonical, digest, parse};
use outreach_core::{
    Environment,
    ingest::{Replay, event_summary},
    object,
    task_writes::{Edit, WORKFLOW_CHANGED},
};
use outreach_ledger::{
    Ledger,
    checkpoint::{Checkpoints, DirectoryStore, Pointer, SnapshotStore},
    writer::Writer,
};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
};
static SEQ: AtomicUsize = AtomicUsize::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "rust-ledger-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn python(script: &str, args: &[&Path]) {
    let output = Command::new("python3.12")
        .arg("-c")
        .arg(script)
        .args(args)
        .current_dir(engine())
        .env("OUTREACH_DATA_ROOT", args.last().unwrap())
        .env("GITHUB_ACTIONS", "false")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
fn engine() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..")
}
fn request(id: &str) -> Value {
    parse(&format!(r#"{{"schema_version":1,"id":"{id}","kind":"reply","owner":"contact","source_revision":"{}","workflow_hash":"{}","inputs":{{}}}}"#,"a".repeat(40),"b".repeat(64))).unwrap()
}
fn edit(writer: &mut Writer, edit: Edit<'_>) -> Value {
    let workflow = |_: &str| Ok(Value::Null);
    let env = Environment {
        config: object([]),
        tables: object([]),
        workflow: &workflow,
    };
    let resource = |_: &Value| Ok(vec![]);
    let before = writer.tables().unwrap();
    let base = digest(&before).unwrap();
    let mut replay = Replay::new(before, 0, 1.25, &env, &resource);
    let row = replay.write_task(edit).unwrap();
    writer.apply(&base, &replay.tables).unwrap();
    row
}
#[test]
fn python_and_rust_task_edits_have_exact_cells_and_stale_rollback() {
    let temp = Temp::new();
    let path = temp.0.join("rust.sqlite3");
    let mut writer = Writer::open(&path, event_summary).unwrap();
    assert!(Writer::open(&path, event_summary).is_err());
    let alias = temp.0.join("alias.sqlite3");
    fs::hard_link(&path, &alias).unwrap();
    assert!(Writer::open(&alias, event_summary).is_err());
    fs::remove_file(&alias).unwrap();
    edit(&mut writer, Edit::Add(&request("task")));
    edit(
        &mut writer,
        Edit::Update {
            id: "task",
            expected: 1,
            state: "held",
            data: object([("reason", WORKFLOW_CHANGED.into())]),
        },
    );
    edit(
        &mut writer,
        Edit::Repin {
            id: "task",
            expected: 2,
            workflow: &"c".repeat(64),
            source: &"d".repeat(40),
            policy: None,
            reason: WORKFLOW_CHANGED,
        },
    );
    let tables = writer.tables().unwrap();
    let id = tables["tasks"]["rows"][1]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    edit(
        &mut writer,
        Edit::Claim {
            id: &id,
            limit: 2,
            ignore: &BTreeSet::new(),
        },
    );
    let before = writer.tables().unwrap();
    let invalid_base = "0".repeat(64);
    assert_eq!(
        writer
            .apply(&invalid_base, &before)
            .unwrap_err()
            .to_string(),
        "Stale task writer"
    );
    assert_eq!(writer.tables().unwrap(), before);
    let snapshot = writer.snapshot(&temp.0).unwrap();
    assert_eq!(
        Ledger::open(&snapshot.path).unwrap().tasks().unwrap().len(),
        2
    );
    drop(writer);
    python(
        r#"
import sys,sqlite3
from managed.tasks import Tasks,WORKFLOW_CHANGED
from managed.queue import canonical
from pathlib import Path
root=Path(sys.argv[1]); p=Tasks(root/'python.sqlite3',clock=lambda:1.25)
r={'schema_version':1,'id':'task','kind':'reply','owner':'contact','source_revision':'a'*40,'workflow_hash':'b'*64,'inputs':{}}
p.add(r);p.update('task',1,'held',{'reason':WORKFLOW_CHANGED})
r=p.repin('task',2,'c'*64,'d'*40);p.claim(r['id'],2)
a=sqlite3.connect(root/'rust.sqlite3')
for name, in p.db.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"):
    expected=[tuple(r) for r in p.db.execute(f'SELECT * FROM "{name}" ORDER BY rowid')]
    actual=list(a.execute(f'SELECT * FROM "{name}" ORDER BY rowid'))
    assert actual==expected,name
p.update(r['id'],r['revision']+1,'held',{'reason':'Python after Rust','number':10**100,'float':-0.0})
p.close()
q=Tasks(root/'rust.sqlite3',clock=lambda:1.25)
row=q.get(r['id']);q.update(row['id'],row['revision'],'held',{'reason':'Python after Rust','number':10**100,'float':-0.0});q.close()
"#,
        &[&temp.0],
    );
    let mut writer = Writer::open(&path, event_summary).unwrap();
    assert_eq!(
        writer.tables().unwrap(),
        Writer::open(&temp.0.join("python.sqlite3"), event_summary)
            .unwrap()
            .tables()
            .unwrap()
    );
    let before = writer.tables().unwrap();
    let mut invalid = before.clone();
    invalid["tasks"]["rows"][0]["request"] = Value::Null;
    invalid["tasks"]["rows"][0]["owner"] = Value::Null;
    assert!(writer.apply(&digest(&before).unwrap(), &invalid).is_err());
    assert_eq!(writer.tables().unwrap(), before);
}
#[test]
fn repeated_repins_preserve_sqlite_arrival_key_through_recovery_and_restore() {
    let temp = Temp::new();
    python(
        r#"
import sys
from pathlib import Path
from managed.tasks import Tasks
root=Path(sys.argv[1]);p=Tasks(root/'rust.sqlite3',clock=lambda:1.25)
r={'schema_version':1,'id':'first','kind':'reply','owner':'first-owner','source_revision':'a'*40,'workflow_hash':'b'*64,'inputs':{}}
p.add(r)
p.db.execute("UPDATE tasks SET rowid=31 WHERE id='first'")
p.add({**r,'id':'later','owner':'later-owner'})
p.snapshot(root/'python.sqlite3');p.close()
q=Tasks(root/'python.sqlite3',clock=lambda:1.25)
r=q.get('first');r=q.repin(r['id'],r['revision'],'c'*64,'c'*40)
r=q.update(r['id'],r['revision'],'queued',{})
r=q.repin(r['id'],r['revision'],'d'*64,'d'*40)
assert r['queue_order']==31
q.update(r['id'],r['revision'],'queued',{'queue_order':999,'transport_retries':2})
assert q.get(r['id'])['queue_order']==31
q.close()
"#,
        &[&temp.0],
    );
    let path = temp.0.join("rust.sqlite3");
    let mut writer = Writer::open(&path, event_summary).unwrap();
    let first = edit(
        &mut writer,
        Edit::Repin {
            id: "first",
            expected: 1,
            workflow: &"c".repeat(64),
            source: &"c".repeat(40),
            policy: None,
            reason: WORKFLOW_CHANGED,
        },
    );
    assert_eq!(first["data"]["queue_order"], 31);
    let id = first["id"].as_str().unwrap();
    let first = edit(
        &mut writer,
        Edit::Update {
            id,
            expected: first["revision"].as_i64().unwrap(),
            state: "queued",
            data: object([]),
        },
    );
    drop(writer);
    let mut writer = Writer::open(&path, event_summary).unwrap();
    let second = edit(
        &mut writer,
        Edit::Repin {
            id,
            expected: first["revision"].as_i64().unwrap(),
            workflow: &"d".repeat(64),
            source: &"d".repeat(40),
            policy: None,
            reason: WORKFLOW_CHANGED,
        },
    );
    let second = edit(
        &mut writer,
        Edit::Update {
            id: second["id"].as_str().unwrap(),
            expected: second["revision"].as_i64().unwrap(),
            state: "queued",
            data: object([("queue_order", 999.into()), ("transport_retries", 2.into())]),
        },
    );
    assert_eq!(second["data"]["queue_order"], 31);
    drop(writer);
    python(
        r#"
import sys,sqlite3
from pathlib import Path
root=Path(sys.argv[1]);a=sqlite3.connect(root/'rust.sqlite3');b=sqlite3.connect(root/'python.sqlite3')
for name, in b.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"):
    assert list(a.execute(f'SELECT rowid,* FROM "{name}" ORDER BY rowid'))==list(b.execute(f'SELECT rowid,* FROM "{name}" ORDER BY rowid')),name
"#,
        &[&temp.0],
    );
}
#[test]
fn all_committed_scenarios_round_trip_python_to_rust_to_python() {
    let temp = Temp::new();
    let cases = engine().join("scenarios/cases");
    python(
        r#"
import sys,json
from pathlib import Path
from managed.tasks import Tasks
from managed.queue import Queue
from managed.scenario_contract import load
cases,root=map(Path,sys.argv[1:])
for i,path in enumerate(sorted(cases.glob('*.json'))):
    c=json.loads(path.read_text());p=Tasks(root/f'{i}.sqlite3',clock=lambda:1.25)
    if 'items' in c['initial_rows']: Queue(p.path,{'reply':'e'*64}).close()
    tables=c['initial_rows']
    from managed.queue import canonical
    for row in tables.get('pipeline_state',{}).get('rows',[]):
        if isinstance(row['payload'],str):row['payload']=canonical(row['payload'])
    load(p,tables);p.close()
"#,
        &[&cases, &temp.0],
    );
    let mut paths = fs::read_dir(&cases)
        .unwrap()
        .map(|p| p.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .collect::<Vec<_>>();
    paths.sort();
    assert!(paths.len() >= 2207);
    for (index, path) in paths.iter().enumerate() {
        let case = parse(&fs::read_to_string(path).unwrap()).unwrap();
        let mut writer =
            Writer::open(&temp.0.join(format!("{index}.sqlite3")), event_summary).unwrap();
        let base = digest(&writer.tables().unwrap()).unwrap();
        writer
            .apply(&base, &case["expected_final_rows"])
            .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        // Read-only views open the actual Rust SQLite backup unchanged.
        let dir = temp.0.join(format!("backup-{index}"));
        fs::create_dir(&dir).unwrap();
        let snapshot = writer.snapshot(&dir).unwrap();
        assert_eq!(
            canonical(
                &Ledger::open(&snapshot.path)
                    .unwrap()
                    .replay_snapshot()
                    .unwrap()
            )
            .unwrap(),
            canonical(&writer.tables().unwrap()).unwrap()
        );
        fs::remove_dir_all(dir).unwrap();
    }
    python(
        r#"
import sys,json
from pathlib import Path
from managed.tasks import Tasks
from managed.scenario_contract import dump,logical
from managed.queue import canonical
cases,root=map(Path,sys.argv[1:])
for i,path in enumerate(sorted(cases.glob('*.json'))):
    c=json.loads(path.read_text());p=Tasks(root/f'{i}.sqlite3',clock=lambda:1.25)
    actual=logical(dump(p));expected=logical(c['expected_final_rows'])
    for name in expected:
        if canonical(actual[name])!=canonical(expected[name]):
            for j,(a,b) in enumerate(zip(actual[name]['rows'],expected[name]['rows'])):
                for key in b:
                    assert canonical(a[key])==canonical(b[key]),(path.name,name,j,key,repr(a[key])[:250],repr(b[key])[:250])
            raise AssertionError((path.name,name,len(actual[name]['rows']),len(expected[name]['rows'])))
    p.close()
"#,
        &[&cases, &temp.0],
    );
}
#[test]
fn generation_fence_debounce_restart_and_run_history() {
    let temp = Temp::new();
    let store = temp.0.join("store");
    let mut a = Checkpoints::restore(
        DirectoryStore::open(&store).unwrap(),
        &temp.0.join("a"),
        "run-a".into(),
        event_summary,
    )
    .unwrap();
    let mut b = Checkpoints::restore(
        DirectoryStore::open(&store).unwrap(),
        &temp.0.join("b"),
        "run-b".into(),
        event_summary,
    )
    .unwrap();
    let tables = a.writer().tables().unwrap();
    let first = a.force(&tables, 0.0).unwrap();
    assert_eq!(first.generation, 1);
    assert!(
        b.force(&tables, 0.0)
            .unwrap_err()
            .to_string()
            .contains("Stale ledger")
    );
    assert_eq!(a.force(&tables, 1.0).unwrap().digest, first.digest);
    let mut changed = tables.clone();
    changed["pipeline_state"]["rows"] = Value::Array(vec![object([
        ("key", "synthetic".into()),
        ("payload", "digest-string".into()),
    ])]);
    assert!(a.save(&changed, false, 44.0).unwrap().is_none());
    let second = a.force(&changed, 44.0).unwrap();
    assert_eq!(second.generation, 2);
    let mut restart = Checkpoints::restore(
        DirectoryStore::open(&store).unwrap(),
        &temp.0.join("restart"),
        "run-a".into(),
        event_summary,
    )
    .unwrap();
    let restart_tables = restart.writer().tables().unwrap();
    let same = restart.force(&restart_tables, 46.0).unwrap();
    assert_eq!(same.generation, 2);
    let mut next = Checkpoints::restore(
        DirectoryStore::open(&store).unwrap(),
        &temp.0.join("next"),
        "run-c".into(),
        event_summary,
    )
    .unwrap();
    assert_eq!(next.force(&restart_tables, 47.0).unwrap().generation, 3);
    assert_eq!(next.pointer().value()["run_history"][0]["generation"], 2);
    assert!(
        a.force(&changed, 48.0).is_err(),
        "stale same-input writer must not acknowledge old receipt"
    );
}

struct Uncertain {
    inner: DirectoryStore,
    fail: bool,
    prune_fail: bool,
}
impl SnapshotStore for Uncertain {
    fn pointer(&mut self) -> outreach_ledger::Result<Pointer> {
        self.inner.pointer()
    }
    fn read(&mut self, n: &str) -> outreach_ledger::Result<Vec<u8>> {
        self.inner.read(n)
    }
    fn upload_retained(&mut self, n: &str, b: &[u8]) -> outreach_ledger::Result<()> {
        self.inner.upload_retained(n, b)
    }
    fn commit(&mut self, e: &Pointer, c: &Pointer) -> outreach_ledger::Result<()> {
        self.inner.commit(e, c)?;
        if self.fail {
            self.fail = false;
            return Err("Uncertain commit".into());
        }
        Ok(())
    }
    fn prune(&mut self, _: &Pointer) -> outreach_ledger::Result<()> {
        if self.prune_fail {
            self.prune_fail = false;
            Err("prune failed".into())
        } else {
            Ok(())
        }
    }
}
#[test]
fn uncertain_commit_uses_original_generation_and_never_acknowledges_failed_save() {
    let temp = Temp::new();
    let mut saver = Checkpoints::restore(
        Uncertain {
            inner: DirectoryStore::open(&temp.0.join("store")).unwrap(),
            fail: true,
            prune_fail: true,
        },
        &temp.0.join("work"),
        "run".into(),
        event_summary,
    )
    .unwrap();
    let tables = saver.writer().tables().unwrap();
    assert!(saver.force(&tables, 1.0).is_err());
    assert!(saver.restored().is_none());
    let r = saver.force(&tables, 2.0).unwrap();
    assert_eq!(r.generation, 1);
    assert!(saver.prune_failed);
    assert_eq!(saver.pointer().generation(), 1);
    let mut changed = tables.clone();
    changed["pipeline_state"]["rows"] = Value::Array(vec![object([
        ("key", "synthetic".into()),
        ("payload", "changed".into()),
    ])]);
    assert_eq!(saver.force(&changed, 3.0).unwrap().generation, 2);
    assert!(
        saver.prune_failed,
        "a later successful prune must retain the earlier failure"
    );
}

#[test]
fn repin_boundary_cases_match_python_including_parent_and_pipeline_retargeting() {
    let temp = Temp::new();
    python(
        r#"
import sys,json
from pathlib import Path
from managed.tasks import Tasks,WORKFLOW_CHANGED,WORKFLOW_PIN_MISMATCH
from managed.queue import canonical
root=Path(sys.argv[1])
for i in range(20):
    p=Tasks(root/f'input-{i}.sqlite3',clock=lambda:1.25)
    r={'schema_version':1,'id':'task','kind':'reply','owner':'contact','source_revision':'a'*40,'workflow_hash':'b'*64,'inputs':{}}
    if 15<=i<=18:r['kind']='shortnote'
    p.add(r)
    task_id='task'
    if i==1:p.update('task',1,'held',{'reason':WORKFLOW_CHANGED,'execution_history':[{'original':'handle'}]})
    if i==2:p.update('task',1,'held',{'result':{'outcome':'hold','packet':None,'artifacts':[],'report':'Policy identity mismatch: synthetic'}})
    if i==3:p.update('task',1,'queued',{'credit_waiting':True,'credit_retries':2,'transport_retries':1,'capacity_retries':3,'ignore':'value'})
    if i==4:
        p.add({**r,'id':'parent'})
        p.update('parent',1,'superseded',{'continuation_id':'task','original_key':'key'})
        p.db.execute('INSERT INTO pipeline_sources VALUES(?,?,?,?,?)',('result','identity','{}',0,'task'))
    if i==5:p.update('task',1,'held',{'reason':'other hold','unknown':'preserved'})
    if i==8:p.update('task',1,'running',{'operation_id':'original-operation'})
    if i==9:
        task_id='legacy-'+('x'*200)
        r={**r,'id':task_id}
        from managed.tasks import digest
        p.db.execute('UPDATE tasks SET id=?,request=?,request_hash=? WHERE id=?',(task_id,canonical(r),digest(r),'task'))
        p.db.execute('UPDATE task_events SET id=? WHERE id=?',(task_id,'task'))
    if 10<=i<=13:
        whitespace=chr(0x1c+i-10)
        p.update('task',1,'held',{'result':{'outcome':'hold','packet':None,'artifacts':[],
            'report':whitespace+'Policy-identity-mismatch'+whitespace+': synthetic'}})
    if i==14:
        r['inputs']={'thread_id':'synthetic-thread','latest_inbound_message_id':'new',
            'mailbox_observation':{'message_id':'new','at':'2026-12-02T02:00:00Z'},
            'user_answers':[{'answer':'retained answer'}]}
        from managed.tasks import digest
        p.db.execute('UPDATE tasks SET request=?,request_hash=? WHERE id=?',(canonical(r),digest(r),'task'))
        p.update('task',1,'held',{'reason':WORKFLOW_CHANGED,'thread_inputs':{
            'latest_inbound_message_id':'old','mailbox_observation':{'message_id':'old','at':'2026-12-02T01:00:00Z'}}})
    if 15<=i<=18:
        if i==18:p.update('task',1,'running',{'agent_id':'fixture'})
        data={15:{},16:{'sent_receipt':{}},17:{'execution_history':[]},18:{}}[i]
        p.update('task',p.get('task')['revision'],'held',{'reason':WORKFLOW_CHANGED,**data})
    if i==19:
        from managed.queue import Queue
        Queue(None,{'reply':'b'*64},connection=p.db)
        p.update('task',1,'held',{'reason':WORKFLOW_CHANGED})
        p.db.execute("INSERT INTO items VALUES('task','verified',1,'reply','')")
    p.snapshot(root/f'oracle-{i}.sqlite3');p.close()
    q=Tasks(root/f'oracle-{i}.sqlite3',clock=lambda:1.25)
    reason=WORKFLOW_PIN_MISMATCH if i in (2,5,10,11,12,13) else WORKFLOW_CHANGED
    expected=99 if i==6 else q.get(task_id)['revision']
    workflow='b'*64 if i==7 else 'c'*64
    policy='e'*40 if i==2 else None
    try:q.repin(task_id,expected,workflow,'d'*40,reason,policy_revision=policy);error=None
    except ValueError as exc:error=str(exc)
    if i==14:assert error=='Stale task writer',error
    if i in (9,10,11,12,13,15):assert error is None,error
    if i>=16:assert error is not None
    (root/f'edit-{i}.json').write_text(canonical({'id':task_id,'expected':expected,'workflow':workflow,'reason':reason,'policy':policy,'error':error}))
    q.close()
"#,
        &[&temp.0],
    );
    let workflow = |_: &str| Ok(Value::Null);
    let env = Environment {
        config: object([]),
        tables: object([]),
        workflow: &workflow,
    };
    let resource = |_: &Value| Ok(vec![]);
    for i in 0..20 {
        let mut writer =
            Writer::open(&temp.0.join(format!("input-{i}.sqlite3")), event_summary).unwrap();
        let edit =
            parse(&fs::read_to_string(temp.0.join(format!("edit-{i}.json"))).unwrap()).unwrap();
        let before = writer.tables().unwrap();
        let mut replay = Replay::new(before.clone(), 0, 1.25, &env, &resource);
        let result = replay.write_task(Edit::Repin {
            id: edit["id"].as_str().unwrap(),
            expected: edit["expected"].as_i64().unwrap(),
            workflow: edit["workflow"].as_str().unwrap(),
            source: &"d".repeat(40),
            policy: edit["policy"].as_str(),
            reason: edit["reason"].as_str().unwrap(),
        });
        assert_eq!(
            result.err().map(|e| e.to_string()),
            edit["error"].as_str().map(str::to_owned),
            "case {i}"
        );
        if i == 14 {
            assert_eq!(
                replay.tables, before,
                "supersession during add_task must roll back the repin"
            );
        }
        writer
            .apply(&digest(&before).unwrap(), &replay.tables)
            .unwrap();
    }
    python(
        r#"
import sys,sqlite3
from pathlib import Path
root=Path(sys.argv[1])
for i in range(15):
    a=sqlite3.connect(root/f'input-{i}.sqlite3');b=sqlite3.connect(root/f'oracle-{i}.sqlite3')
    for name, in b.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"):
        assert list(a.execute(f'SELECT * FROM "{name}" ORDER BY rowid'))==list(b.execute(f'SELECT * FROM "{name}" ORDER BY rowid')),(i,name)
    a.close();b.close()
"#,
        &[&temp.0],
    );
}

#[test]
fn sequence_restore_rejects_lower_or_missing_high_water_marks_atomically() {
    let temp = Temp::new();
    let mut writer = Writer::open(&temp.0.join("sequence.sqlite3"), event_summary).unwrap();
    edit(&mut writer, Edit::Add(&request("task")));
    let initial = writer.tables().unwrap();
    let mut raised = initial.clone();
    raised["sqlite_sequence"]["rows"][0]["seq"] = 100.into();
    writer.apply(&digest(&initial).unwrap(), &raised).unwrap();
    let before = writer.tables().unwrap();
    for mode in ["lower", "omit", "duplicate"] {
        let mut invalid = before.clone();
        invalid["tasks"]["rows"][0]["data"] = object([("reason", "must roll back".into())]);
        if mode == "omit" {
            invalid["sqlite_sequence"]["rows"] = Value::Array(vec![]);
        } else {
            invalid["sqlite_sequence"]["rows"][0]["seq"] = 99.into();
            if mode == "duplicate" {
                invalid["sqlite_sequence"]["rows"]
                    .as_array_mut()
                    .unwrap()
                    .push(before["sqlite_sequence"]["rows"][0].clone());
            }
        }
        assert_eq!(
            writer
                .apply(&digest(&before).unwrap(), &invalid)
                .unwrap_err()
                .to_string(),
            "Ledger sequence cannot decrease"
        );
        assert_eq!(writer.tables().unwrap(), before);
    }
    edit(
        &mut writer,
        Edit::Update {
            id: "task",
            expected: 1,
            state: "held",
            data: object([]),
        },
    );
    let after = writer.tables().unwrap();
    assert_eq!(after["task_events"]["rows"][1]["seq"], 101);
    assert_eq!(after["sqlite_sequence"]["rows"][0]["seq"], 101);
    // Explicit event insertion must not lower the new SQLite high-water mark.
    let mut invalid = after.clone();
    let mut event = invalid["task_events"]["rows"][1].clone();
    event["seq"] = 200.into();
    invalid["task_events"]["rows"]
        .as_array_mut()
        .unwrap()
        .push(event);
    assert_eq!(
        writer
            .apply(&digest(&after).unwrap(), &invalid)
            .unwrap_err()
            .to_string(),
        "Ledger sequence cannot decrease"
    );
    assert_eq!(writer.tables().unwrap(), after);
}

#[test]
fn migration_is_resumable_and_history_keeps_exact_review_marker_bytes() {
    let temp = Temp::new();
    python(
        r#"
import sys,sqlite3
from pathlib import Path
from managed.tasks import Tasks
from managed.queue import canonical
root=Path(sys.argv[1])
for phase in ('missing','vacuum','done'):
    p=Tasks(root/f'{phase}.sqlite3',clock=lambda:1.25)
    p.db.execute('DELETE FROM task_migrations')
    if phase!='missing':p.db.execute('INSERT INTO task_migrations VALUES(?,?)',('compact-task-events-v1',phase))
    for seq,data in enumerate([{'result':{'large':'payload'},'reason':'x'*400,'credit_retries':True,'transport_retries':5},{'review':'exact-marker'}],1):
        p.db.execute('INSERT INTO task_events VALUES(?,?,?,?,?,?)',(seq,'historical','held',seq,1.25,canonical(data)))
    p.snapshot(root/f'oracle-{phase}.sqlite3');p.close()
    q=Tasks(root/f'oracle-{phase}.sqlite3');q.close()
"#,
        &[&temp.0],
    );
    for phase in ["missing", "vacuum", "done"] {
        let writer = Writer::open(&temp.0.join(format!("{phase}.sqlite3")), event_summary).unwrap();
        let expected = Ledger::open(&temp.0.join(format!("oracle-{phase}.sqlite3")))
            .unwrap()
            .replay_snapshot()
            .unwrap();
        assert_eq!(
            canonical(&writer.tables().unwrap()).unwrap(),
            canonical(&expected).unwrap()
        );
    }
}

struct Delegates;
impl outreach_core::mathesis_delivery::DeliveryServices for Delegates {
    fn ledger_tag(&self) -> &str {
        "synthetic"
    }
    fn save_forced(
        &mut self,
        _: &Value,
    ) -> outreach_core::mathesis_delivery::StageResult<outreach_core::persistence::SavedSnapshot>
    {
        panic!("persistence must use SQLite")
    }
    fn save(&mut self, _: &Value) -> outreach_core::mathesis_delivery::StageResult<()> {
        panic!("persistence must use SQLite")
    }
    fn source(
        &mut self,
        _: &Value,
    ) -> outreach_core::mathesis_delivery::StageResult<outreach_core::mathesis_delivery::SourceFile>
    {
        unreachable!()
    }
    fn allow(&mut self, _: &str, _: &str) -> bool {
        true
    }
    fn queue_public_link(
        &mut self,
        _: outreach_core::persistence::Persisted<outreach_core::mathesis_delivery::LinkIntent>,
    ) -> outreach_core::mathesis_delivery::StageResult<Value> {
        unreachable!()
    }
}
#[test]
fn sealed_port_acknowledges_only_read_back_snapshots_and_retains_previous_on_failure() {
    use outreach_cli::persistence::SqliteServices;
    use outreach_core::{mathesis_delivery::DeliveryServices, persistence::Ledger as Sealed};
    let temp = Temp::new();
    let store = temp.0.join("store");
    let checkpoints = Checkpoints::restore(
        Uncertain {
            inner: DirectoryStore::open(&store).unwrap(),
            fail: true,
            prune_fail: true,
        },
        &temp.0.join("work"),
        "run".into(),
        event_summary,
    )
    .unwrap();
    let initial = checkpoints.writer().tables().unwrap();
    let mut ledger = Sealed::new(SqliteServices {
        checkpoints,
        delegates: Delegates,
        clock: || 1.0,
    });
    assert!(ledger.save_forced(&initial).is_err());
    assert!(ledger.saved_snapshot().is_none());
    let saved = ledger.save_forced(&initial).unwrap();
    assert_eq!(saved.generation, 1);
    assert_eq!(
        ledger.saved_snapshot().unwrap().1,
        digest(&initial).unwrap()
    );
    // Saving after a task insert must remain a no-op on an unchanged input,
    // including new task_events that have acquired raw audit metadata in SQL.
    let row = edit(
        ledger.services_mut().checkpoints.writer_mut(),
        Edit::Add(&request("new-task")),
    );
    assert_eq!(row["revision"], 1);
    let tables = ledger.services().checkpoints.writer().tables().unwrap();
    let next = ledger.save_forced(&tables).unwrap();
    assert_eq!(next.generation, 2);
    assert_eq!(ledger.save_forced(&tables).unwrap().generation, 2);
    let mut invalid = tables.clone();
    invalid["tasks"]["rows"][0]["owner"] = Value::Null;
    let error = ledger.save_forced(&invalid).unwrap_err();
    assert!(error.is_a("IntegrityError") && error.is_a("DatabaseError") && error.is_a("Exception"));
    assert_eq!(ledger.saved_snapshot().unwrap().0.digest, next.digest);
    let mut stale = ledger.services().checkpoints.pointer().value().clone();
    stale["snapshot"]["sha256"] = "f".repeat(64).into();
    fs::write(store.join("pointer.json"), canonical(&stale).unwrap()).unwrap();
    assert!(ledger.save_forced(&tables).is_err());
    assert_eq!(ledger.saved_snapshot().unwrap().0.digest, next.digest);
}

struct Corrupt(DirectoryStore);
impl SnapshotStore for Corrupt {
    fn pointer(&mut self) -> outreach_ledger::Result<Pointer> {
        self.0.pointer()
    }
    fn read(&mut self, n: &str) -> outreach_ledger::Result<Vec<u8>> {
        let mut bytes = self.0.read(n)?;
        bytes.push(0);
        Ok(bytes)
    }
    fn upload_retained(&mut self, n: &str, b: &[u8]) -> outreach_ledger::Result<()> {
        self.0.upload_retained(n, b)
    }
    fn commit(&mut self, _: &Pointer, _: &Pointer) -> outreach_ledger::Result<()> {
        panic!("readback mismatch must precede pointer commit")
    }
}
#[test]
fn failed_asset_readback_cannot_publish_or_acknowledge_a_snapshot() {
    let temp = Temp::new();
    let store = temp.0.join("store");
    let mut checkpoints = Checkpoints::restore(
        Corrupt(DirectoryStore::open(&store).unwrap()),
        &temp.0.join("work"),
        "run".into(),
        event_summary,
    )
    .unwrap();
    let tables = checkpoints.writer().tables().unwrap();
    assert!(
        checkpoints
            .force(&tables, 1.0)
            .unwrap_err()
            .to_string()
            .contains("readback mismatch")
    );
    assert!(checkpoints.restored().is_none());
    assert_eq!(
        DirectoryStore::open(&store)
            .unwrap()
            .pointer()
            .unwrap()
            .generation(),
        0
    );
}

struct Counted {
    inner: DirectoryStore,
    reads: std::rc::Rc<std::cell::Cell<usize>>,
}
impl SnapshotStore for Counted {
    fn pointer(&mut self) -> outreach_ledger::Result<Pointer> {
        self.reads.set(self.reads.get() + 1);
        self.inner.pointer()
    }
    fn read(&mut self, n: &str) -> outreach_ledger::Result<Vec<u8>> {
        self.inner.read(n)
    }
    fn upload_retained(&mut self, n: &str, b: &[u8]) -> outreach_ledger::Result<()> {
        self.inner.upload_retained(n, b)
    }
    fn commit(&mut self, e: &Pointer, c: &Pointer) -> outreach_ledger::Result<()> {
        self.inner.commit(e, c)
    }
}
#[test]
fn ordinary_saves_debounce_without_network_and_measure_from_completion() {
    let temp = Temp::new();
    let reads = std::rc::Rc::new(std::cell::Cell::new(0));
    let mut saver = Checkpoints::restore(
        Counted {
            inner: DirectoryStore::open(&temp.0.join("store")).unwrap(),
            reads: reads.clone(),
        },
        &temp.0.join("work"),
        "run".into(),
        event_summary,
    )
    .unwrap();
    let tables = saver.writer().tables().unwrap();
    let mut clock = [0.0, 10.0].into_iter();
    saver
        .force_with_clock(&tables, &mut || clock.next().expect("clock observations"))
        .unwrap();
    let baseline = reads.get();
    let mut changed = tables.clone();
    changed["pipeline_state"]["rows"] = Value::Array(vec![object([
        ("key", "synthetic".into()),
        ("payload", true.into()),
    ])]);
    assert!(saver.save(&changed, false, 50.0).unwrap().is_none());
    assert_eq!(
        reads.get(),
        baseline,
        "ordinary debounce must not read GitHub"
    );
    assert!(saver.save(&changed, false, 55.0).unwrap().is_some());
    let baseline = reads.get();
    assert!(saver.save(&changed, false, 56.0).unwrap().is_none());
    assert_eq!(reads.get(), baseline);
    saver.force(&changed, 56.0).unwrap();
    assert!(
        reads.get() > baseline,
        "forced no-op must verify the generation fence"
    );
}
