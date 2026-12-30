//! Full command against synthetic Python-created SQLite; no network transport.
use outreach_canon::{parse, sha256};
use std::{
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
            "shadow-tick-{}-{}",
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
fn engine() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..")
}
fn fixture(root: &Path) {
    let result=Command::new("python3.12").args(["-c",r#"
import sys,json
from pathlib import Path
from managed.tasks import Tasks
from scenarios.runner import load
root=Path(sys.argv[1]); engine=Path.cwd()
case=json.loads((engine/'scenarios/cases/formalization-review-round2-post-ConnectionResetError.json').read_text())
config=case['installation']; config.update(case['config']); config['sandbox_pool']=None
(root/'config.json').write_text(json.dumps(config)); (root/'tables').mkdir()
for name in ('contacts','refusals','decisions','threads','submissions','results','operations','publications','positive'):
 (root/'tables'/f'{name}.json').write_text(json.dumps({name:[]}))
p=Tasks(root/'snapshot.sqlite3',clock=lambda:case['now']); load(p,case['initial_rows']); p.close()
proxy=config['credentials']['nyx_base_url']+'/api/v1/proxy/s/'+config['github']['service']
endpoint=proxy+'/repos/the-omega-institute/trureturing-requests/issues?state=all&sort=created&direction=asc&per_page=100&page=1&_nyxid_via='+config['github']['user_service_id']
reads=[{'provider':'github','method':'GET','endpoint':endpoint,'status':200,'json':[]}]
(root/'reads.json').write_text(json.dumps(reads))
"#]).arg(root).current_dir(engine()).output().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn queued_chain_order_matches_python_claims_in_shadow_tick() {
    for name in [
        "global",
        "priority-lanes",
        "followup",
        "local-kinds-saved",
        "local-kinds-two-groups",
    ] {
        let temp = Temp::new();
        fixture(&temp.0);
        let setup = Command::new("python3.12")
            .args([
                "-c",
                r#"
import sys,json,base64
from pathlib import Path
from managed.tasks import Tasks
from scenarios.runner import load
root=Path(sys.argv[1]); name=sys.argv[2]
case=json.loads((Path.cwd()/'scenarios/cases'/('admission-chain-'+name+'.json')).read_text())
config=json.loads((root/'config.json').read_text());config.pop('kind_quota',None);config.update(case['config'])
config['pipeline']={'enabled':False};config['automation']={'enabled':False}
(root/'config.json').write_text(json.dumps(config))
for name,raw in case['initial_files'].items():(root/name).write_bytes(base64.b64decode(raw))
p=Tasks(root/'snapshot.sqlite3',clock=lambda:case['now'])
p.db.execute('DELETE FROM tasks');p.db.execute('DELETE FROM task_events')
load(p,case['initial_rows']);p.close()
base=config['cma']['token_base_url'].rstrip('/')
reads=[dict(provider='cma',method='GET',endpoint=base+'/api/v1/sandboxes/'+sandbox,
            status=200,json=dict(status='active')) for sandbox in case.get('pool_available',[])]
(root/'reads.json').write_text(json.dumps(reads))
(root/'expected.json').write_text(json.dumps([r['id'] for r in case['expected_result']]))
"#,
            ])
            .arg(&temp.0)
            .arg(name)
            .current_dir(engine())
            .output()
            .unwrap();
        assert!(
            setup.status.success(),
            "{}",
            String::from_utf8_lossy(&setup.stderr)
        );
        let before = fs::read(temp.0.join("snapshot.sqlite3")).unwrap();
        let output = tick(&temp.0, &[]);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report = parse(std::str::from_utf8(&output.stdout).unwrap()).unwrap();
        let queued = report["coverage_gaps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|gap| gap["stage"] == "execution-admission")
            .unwrap_or_else(|| panic!("missing queued work for {name}: {report:?}"));
        let expected = parse(&fs::read_to_string(temp.0.join("expected.json")).unwrap()).unwrap();
        let ids = queued["task_ids"].as_array().unwrap();
        let expected = expected.as_array().unwrap();
        let local = report["coverage_gaps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|gap| gap["stage"] == "local-admission-checks");
        if name.starts_with("local-kinds-") {
            assert_eq!(ids, expected, "{name}");
            assert_eq!(
                local.unwrap()["task_ids"],
                parse(r#"["new-note","revision","contact","mathesis","correspondence"]"#).unwrap(),
                "{name}"
            );
        } else {
            assert!(local.is_none(), "{name}");
            assert_eq!(&ids[..expected.len()], expected, "{name}");
        }
        assert_eq!(before, fs::read(temp.0.join("snapshot.sqlite3")).unwrap());
    }
}

fn tick(root: &Path, extra: &[&str]) -> std::process::Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_outreach"));
    cmd.args(["tick", "--shadow", "--snapshot"])
        .arg(root.join("snapshot.sqlite3"))
        .arg("--root")
        .arg(root)
        .arg("--engine-root")
        .arg(engine())
        .args(["--now", "1999999900", "--observations"])
        .arg(root.join("reads.json"))
        .args(extra);
    cmd.output().unwrap()
}

#[test]
fn backlog_budget_matches_python_for_due_and_stuck_rows() {
    use outreach_cli::tick::budget::Budget;
    use outreach_core::object;
    use std::collections::BTreeMap;
    let output = Command::new("python3.12")
        .args([
            "-c",
            r#"
import json, os
from managed.control import stage_reserves
result=[]
for budget in (100,540):
 for requested in (0,240,600):
  os.environ['OUTREACH_DELIVERY_BACKLOG_RESERVE_SECONDS']=str(requested)
  for due in (False,True):
   result.append([budget, requested, due, stage_reserves(budget, awaiting_mailbox=due)['delivery']])
print(json.dumps(result))
"#,
        ])
        .current_dir(engine())
        .env("OUTREACH_DELIVERY_RESERVE_SECONDS", "90")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let expected = parse(std::str::from_utf8(&output.stdout).unwrap()).unwrap();
    for case in expected.as_array().unwrap() {
        let seconds = case[0].as_f64().unwrap();
        let mut b = Budget::new(0., seconds, 30., &outreach_canon::Value::Null).unwrap();
        b.configure(
            &object([]),
            &[],
            &BTreeMap::from([("delivery-backlog".into(), case[1].as_f64().unwrap())]),
            case[2].as_bool().unwrap(),
        )
        .unwrap();
        assert_eq!(b.reserves["delivery"].seconds, case[3].as_f64().unwrap());
    }
}

#[test]
fn memory_resources_are_optional_fenced_gets_and_preserve_pool_projection() {
    let temp = Temp::new();
    fixture(&temp.0);
    let setup = Command::new("python3.12").args(["-c", r#"
import sys,json
from pathlib import Path
from managed.tasks import Tasks
root=Path(sys.argv[1]); config=json.loads((root/'config.json').read_text())
config['sandbox_pool']=dict(max_sandboxes=1,agents_per_sandbox=6,memory_admission={})
(root/'config.json').write_text(json.dumps(config))
p=Tasks(root/'snapshot.sqlite3',clock=lambda:1999999900.0)
p.db.execute('DELETE FROM tasks');p.db.execute('DELETE FROM task_events')
row=p.add(dict(schema_version=1,id='memory-live',kind='research',owner='synthetic-owner',inputs={},source_revision='a'*40,workflow_hash='e'*64))
p.update(row['id'],row['revision'],'running',dict(agent_id='agt_memory',sandbox_id='sbx_memory'))
p.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',('sandbox_pool',json.dumps([dict(sandbox_id='sbx_memory',workspace_id='wks_memory',state='active',agents_placed=1)])))
p.close()
base=config['cma']['token_base_url'].rstrip('/')
(root/'reads.json').write_text(json.dumps([dict(provider='cma',method='GET',endpoint=base+'/api/v1/sandboxes/sbx_memory',status=200,json=dict(status='active',limits={'max_agents_per_workspace':16}))]))
"#]).arg(&temp.0).current_dir(engine()).output().unwrap();
    assert!(
        setup.status.success(),
        "{}",
        String::from_utf8_lossy(&setup.stderr)
    );
    let before = fs::read(temp.0.join("snapshot.sqlite3")).unwrap();
    for available in [false, true] {
        if available {
            let setup = Command::new("python3.12").args(["-c", r#"
import sys,json
from pathlib import Path
root=Path(sys.argv[1]); config=json.loads((root/'config.json').read_text())
reads=json.loads((root/'reads.json').read_text())
reads.append(dict(provider='cma',method='GET',endpoint=config['cma']['token_base_url'].rstrip('/')+'/api/v1/agents/agt_memory/resources',status=200,json=dict(sandbox_id='sbx_memory',memory_bytes_used=1073741824,memory_bytes_limit=8589934592,memory_bytes_peak=None,cpu_millis_limit=None,kills=0,allocation_failures=0)))
(root/'reads.json').write_text(json.dumps(reads))
"#]).arg(&temp.0).current_dir(engine()).output().unwrap();
            assert!(setup.status.success());
        }
        let result = tick(&temp.0, &[]);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let report = parse(std::str::from_utf8(&result.stdout).unwrap()).unwrap();
        let reads: Vec<_> = report["reads"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|v| {
                v["endpoint"]
                    .as_str()
                    .is_some_and(|v| v.ends_with("/resources"))
            })
            .collect();
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0]["method"], "GET");
        assert_eq!(reads[0]["sent"], false);
        assert_eq!(
            report["read_failures"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|v| v["optional"] == true)
                .count(),
            usize::from(!available)
        );
        let memory =
            report["transitions"].as_array().unwrap().iter().find(|v| {
                v["table"] == "pipeline_state" && v["key"] == "[\"sandbox_pool_memory\"]"
            });
        assert!(
            memory.is_some(),
            "{}",
            String::from_utf8_lossy(&result.stdout)
        );
        assert!(
            !report["coverage_gaps"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v["stage"] == "pool-health-reads")
        );
        assert_eq!(before, fs::read(temp.0.join("snapshot.sqlite3")).unwrap());
    }
}
#[test]
fn pool_timeout_survives_idle_and_is_requeued_in_the_final_save() {
    let temp = Temp::new();
    fixture(&temp.0);
    let setup = Command::new("python3.12")
        .args([
            "-c",
            r#"
import sys,json,hashlib
from pathlib import Path
from managed.tasks import Tasks
root=Path(sys.argv[1]); config=json.loads((root/'config.json').read_text())
config['sandbox_pool']=dict(max_sandboxes=2,agents_per_sandbox=6)
(root/'config.json').write_text(json.dumps(config))
p=Tasks(root/'snapshot.sqlite3',clock=lambda:1999999900.0)
p.db.execute('DELETE FROM tasks');p.db.execute('DELETE FROM task_events')
ids=['sbx_first','sbx_due']
for key,value in [('sandbox_pool',[dict(sandbox_id=i,state='active',agents_placed=0) for i in ids]),
                  ('sandbox_pool_health_streaks',{hashlib.sha256(b'sbx_due').hexdigest():5}),
                  ('tick_deferred',{'units':{'pool-health':['sbx_due','sbx_stale']}})]:
    p.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',(key,json.dumps(value)))
p.close()
base=config['cma']['token_base_url'].rstrip('/')
(root/'reads.json').write_text(json.dumps([dict(provider='cma',method='GET',
    endpoint=base+'/api/v1/sandboxes/'+i,status=504,json=dict(status='retired')) for i in ids]))
"#,
        ])
        .arg(&temp.0)
        .current_dir(engine())
        .output()
        .unwrap();
    assert!(
        setup.status.success(),
        "{}",
        String::from_utf8_lossy(&setup.stderr)
    );
    let snapshot = temp.0.join("snapshot.sqlite3");
    let before = fs::read(&snapshot).unwrap();
    let result = tick(&temp.0, &[]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let log = String::from_utf8_lossy(&result.stderr);
    assert_eq!(
        log.matches("pool-health-deferred 2 max_streak=6").count(),
        1
    );
    assert!(!log.contains("sbx_"));
    let report = parse(std::str::from_utf8(&result.stdout).unwrap()).unwrap();
    let reads: Vec<_> = report["reads"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| {
            r["endpoint"]
                .as_str()?
                .split_once("/api/v1/sandboxes/")
                .map(|(_, id)| id)
        })
        .collect();
    assert_eq!(reads, ["sbx_due", "sbx_first"]);
    let changes = report["transitions"].as_array().unwrap();
    assert!(!changes.iter().any(|v| v["key"] == "[\"sandbox_pool\"]"));
    for key in [
        "sandbox_pool_health_streaks",
        "sandbox_pool_operator_checks",
    ] {
        assert!(
            changes
                .iter()
                .any(|v| v["stage"] == "advance" && v["key"] == format!("[\"{key}\"]"))
        );
    }
    let queue = changes
        .iter()
        .find(|v| v["stage"] == "final-save" && v["key"] == "[\"tick_deferred\"]")
        .unwrap();
    let expected = parse(r#"{"key":"tick_deferred","payload":{"units":{"pool-health":["sbx_due","sbx_first"]},"resume":null}}"#).unwrap();
    assert_eq!(
        queue["after_sha256"],
        outreach_canon::digest(&expected).unwrap()
    );
    assert_eq!(fs::read(snapshot).unwrap(), before);
}

#[test]
fn inbox_read_failure_clears_only_intake_deferrals() {
    let temp = Temp::new();
    fixture(&temp.0);
    let setup = Command::new("python3.12").args(["-c", r#"
import json,sys
from pathlib import Path
from managed.tasks import Tasks
root=Path(sys.argv[1])
config=json.loads((root/'config.json').read_text())
config.update(paused=False, mailbox_adapter='microsoft-graph')
config['kinds']['reply']=True
config['mailbox'].update(account='desk@example.org', live_since='2026-10-01T00:00:00Z')
(root/'config.json').write_text(json.dumps(config))
(root/'tables/operations.json').write_text(json.dumps({'processing_boundary':{'mailbox_reconciled':True}}))
p=Tasks(root/'snapshot.sqlite3')
p.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',('tick_deferred',
             json.dumps({'units':{'mailbox-intake':['retry'],'other':['keep']}})))
p.close()
reads=json.loads((root/'reads.json').read_text())
reads.append(dict(provider='graph',method='GET',endpoint='https://graph.microsoft.com/v1.0/me?$select=id,mail,userPrincipalName',
                  status=200,json={'mail':'desk@example.org'}))
(root/'reads.json').write_text(json.dumps(reads))
"#]).arg(&temp.0).current_dir(engine()).output().unwrap();
    assert!(
        setup.status.success(),
        "{}",
        String::from_utf8_lossy(&setup.stderr)
    );
    let snapshot = temp.0.join("snapshot.sqlite3");
    let before = fs::read(&snapshot).unwrap();
    let result = tick(&temp.0, &[]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report = parse(std::str::from_utf8(&result.stdout).unwrap()).unwrap();
    assert!(
        report["reads"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["endpoint"]
                .as_str()
                .is_some_and(|s| s.contains("/mailFolders/inbox/messages?"))),
        "{:?}",
        report["reads"]
    );
    assert!(
        report["stages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["stage"] == "mailbox-intake" && s["status"] == "unavailable-read")
    );
    let changes = report["transitions"].as_array().unwrap();
    assert!(!changes.iter().any(|v| v["key"] == "[\"mailbox\"]"));
    let queue = changes
        .iter()
        .find(|v| v["stage"] == "final-save" && v["key"] == "[\"tick_deferred\"]")
        .unwrap();
    let expected =
        parse(r#"{"key":"tick_deferred","payload":{"units":{"other":["keep"]},"resume":null}}"#)
            .unwrap();
    assert_eq!(
        queue["after_sha256"],
        outreach_canon::digest(&expected).unwrap()
    );
    assert_eq!(fs::read(snapshot).unwrap(), before);
}

#[test]
fn shadow_e2e_preserves_snapshot_private_files_and_original_handles() {
    let temp = Temp::new();
    fixture(&temp.0);
    let snapshot = temp.0.join("snapshot.sqlite3");
    let before = fs::read(&snapshot).unwrap();
    let config = fs::read(temp.0.join("config.json")).unwrap();
    let result = tick(&temp.0, &[]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report = parse(std::str::from_utf8(&result.stdout).unwrap()).unwrap();
    assert_eq!(report["snapshot_sha256"], sha256(&before));
    assert_eq!(report["mode"], "shadow");
    assert_eq!(report["complete"], false);
    let stages: Vec<_> = report["stages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["stage"].as_str().unwrap())
        .collect();
    assert_eq!(
        stages,
        [
            "ingest",
            "oracle-capacity",
            "mailbox-intake",
            "reply-holding",
            "pipeline",
            "advance",
            "automation",
            "delivery",
            "sent-events",
            "mathesis",
            "formalization-requests",
            "prior-work-issues",
            "maintenance",
            "owner-drafts",
            "final-save"
        ]
    );
    let actions = report["actions"].as_array().unwrap();
    assert!(
        !actions.is_empty(),
        "{}",
        String::from_utf8_lossy(&result.stdout)
    );
    assert!(
        actions
            .iter()
            .all(|v| v["sent"] == false && v["receipt"].is_null())
    );
    assert!(
        actions
            .iter()
            .any(|a| a["stage"] == "formalization-requests"
                && a["task_id"] == "bounded-0"
                && a["method"] == "POST")
    );
    assert_eq!(before, fs::read(&snapshot).unwrap());
    assert_eq!(config, fs::read(temp.0.join("config.json")).unwrap());
    assert!(!snapshot.with_extension("sqlite3-wal").exists());
    assert!(!snapshot.with_extension("sqlite3-journal").exists());
    let report_path = temp.0.join("report.json");
    fs::write(&report_path, result.stdout).unwrap();
    let compared = Command::new(env!("CARGO_BIN_EXE_outreach"))
        .args(["tick", "compare", "--report"])
        .arg(report_path)
        .arg("--next-snapshot")
        .arg(snapshot)
        .output()
        .unwrap();
    assert!(
        compared.status.success(),
        "{}",
        String::from_utf8_lossy(&compared.stderr)
    );
    let compared = parse(std::str::from_utf8(&compared.stdout).unwrap()).unwrap();
    assert_eq!(compared["acceptance_complete"], false);
    assert!(
        compared["requests"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["status"] == "provider-receipt-unverified")
    );
}
#[test]
fn nonshadow_and_output_aliases_refused_without_snapshot_mutation() {
    let temp = Temp::new();
    fixture(&temp.0);
    let snapshot = temp.0.join("snapshot.sqlite3");
    let before = fs::read(&snapshot).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_outreach"))
        .args(["tick", "--snapshot"])
        .arg(&snapshot)
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(2));
    let result = tick(&temp.0, &["--output", snapshot.to_str().unwrap()]);
    assert_eq!(result.status.code(), Some(2));
    assert_eq!(before, fs::read(snapshot).unwrap());
}
#[test]
fn missing_read_evidence_is_visible_and_never_invents_empty_inventory() {
    let temp = Temp::new();
    fixture(&temp.0);
    fs::write(temp.0.join("reads.json"), "[]").unwrap();
    let result = tick(&temp.0, &[]);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report = parse(std::str::from_utf8(&result.stdout).unwrap()).unwrap();
    assert!(!report["read_failures"].as_array().unwrap().is_empty());
    assert!(report["actions"].as_array().unwrap().is_empty());
}

#[test]
fn reserve_and_rotation_trace_matches_real_python_tick() {
    use outreach_cli::tick::budget::Budget;
    use outreach_core::{object, string};
    use std::collections::BTreeMap;
    let output=Command::new("python3.12").args(["-c",r#"
import json
from managed.tick import Tick
from managed.control import stage_reserves
traces=[]
for seconds in (0,30,540):
 now=[0.0]; t=Tick(seconds=seconds,clock=lambda:now[0]);t.resume='delivery'
 t.order(['advance','automation','delivery','sent-events','mathesis','formalization-requests','prior-work-issues','maintenance'])
 for stage,n in stage_reserves(seconds).items():
  t.reserve(stage,n,floor=stage=='sent-events',dedicated=stage in {'mailbox-intake','pipeline'},hold=stage!='pipeline')
 t.reserve('reply-holding',10,dedicated=True,hold=False)
 trace=[]
 for stage,at in [('mailbox-intake',0.0),('mailbox-intake',200.0),('delivery',200.0),('sent-events',seconds+1.0),('maintenance',seconds+31.0)]:
  t.current=stage;now[0]=at
  trace.append({'stage':stage,'limit':t.limit(),'allowed':t.allow(stage,'task'),'resume':t.resume})
  if stage!='mailbox-intake' or at==200: t.finished.add(stage)
 traces.append(trace)
print(json.dumps(traces))
"#]).current_dir(engine()).envs([
    ("OUTREACH_ADVANCE_RESERVE_SECONDS","270"),("OUTREACH_DELIVERY_RESERVE_SECONDS","90"),
    ("OUTREACH_MATHESIS_RESERVE_SECONDS","90"),("OUTREACH_SENT_EVENTS_RESERVE_SECONDS","30"),
    ("OUTREACH_INTAKE_RESERVE_SECONDS","60"),("OUTREACH_PIPELINE_RESERVE_SECONDS","30"),
    ("OUTREACH_RESERVE_GRACE_SECONDS","30"),
]).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let expected = parse(std::str::from_utf8(&output.stdout).unwrap()).unwrap();
    let mut traces = vec![];
    for seconds in [0., 30., 540.] {
        let mut b =
            Budget::new(0., seconds, 30., &object([("resume", string("delivery"))])).unwrap();
        b.configure(&object([]), &[], &BTreeMap::new(), false)
            .unwrap();
        let mut trace = vec![];
        for (stage, at) in [
            ("mailbox-intake", 0.),
            ("mailbox-intake", 200.),
            ("delivery", 200.),
            ("sent-events", seconds + 1.),
            ("maintenance", seconds + 31.),
        ] {
            b.enter(stage);
            let limit = b.limit(at);
            let allowed = b.allow(stage, "task", at);
            trace.push(object([
                ("stage", string(stage)),
                ("limit", outreach_canon::float(limit).unwrap()),
                ("allowed", allowed.into()),
                (
                    "resume",
                    b.resume
                        .as_ref()
                        .map(string)
                        .unwrap_or(outreach_canon::Value::Null),
                ),
            ]));
            if stage != "mailbox-intake" || at == 200. {
                b.finish_stage();
            }
        }
        traces.push(outreach_canon::Value::Array(trace));
    }
    assert_eq!(outreach_canon::Value::Array(traces), expected);
}

#[test]
fn collection_repair_and_retirement_keep_independent_shadow_checkpoints() {
    let temp = Temp::new();
    fixture(&temp.0);
    let output = Command::new("python3.12").args(["-c",r#"
import sys,json
from pathlib import Path
from managed.tasks import Tasks
from scenarios.runner import load
root=Path(sys.argv[1]); config=json.loads((root/'config.json').read_text())
config.update(paused=False,kinds={'research':True},max_active=3)
(root/'config.json').write_text(json.dumps(config))
p=Tasks(root/'snapshot.sqlite3',clock=lambda:1999999900.0)
p.db.execute('DELETE FROM tasks');p.db.execute('DELETE FROM task_events')
for name,state in [('collect','running'),('repair','held'),('retire','awaiting-review')]:
 request=dict(schema_version=1,id=name,kind='research',owner=name,inputs={},source_revision='a'*40,workflow_hash='e'*64)
 row=p.add(request);data=dict(agent_id='agt_'+name)
 result=dict(schema_version=1,task_id=name,outcome='completed',report='Checked synthetic result.',artifacts=[],packet=None)
 if name=='collect':data.update(response_id='resp_collect',completed_response=dict(response_id='resp_collect',text=json.dumps(result)))
 elif name=='repair':data.update(response_id='resp_repair',reason='Completed CMA result needs repair: original error',repair_error='Exact original error',response_text=json.dumps(result))
 else:data['result']=result
 p.update(name,row['revision'],state,data)
p.add(dict(schema_version=1,id='queued',kind='research',owner='queued',inputs={},source_revision='a'*40,workflow_hash='e'*64))
p.close()
reads=[]
base=config['cma']['token_base_url'].rstrip('/')
for name in ('collect','repair','retire'):
 reads.append(dict(provider='cma',method='GET',endpoint=base+'/api/v1/agents/agt_'+name,status=200,json=dict(status='ready')))
(root/'reads.json').write_text(json.dumps(reads))
"#]).arg(&temp.0).current_dir(engine()).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let before = fs::read(temp.0.join("snapshot.sqlite3")).unwrap();
    let output = tick(&temp.0, &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report = parse(std::str::from_utf8(&output.stdout).unwrap()).unwrap();
    let actions = report["actions"].as_array().unwrap();
    assert!(report["coverage_gaps"].as_array().unwrap().iter().any(|g| {
        g["stage"] == "execution-admission"
            && g["task_ids"]
                .as_array()
                .unwrap()
                .iter()
                .any(|id| id == "queued")
    }));
    assert!(
        !report["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["task_id"] == "collect")
            .unwrap()["uncovered_stages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|stage| stage == "advance")
    );
    for (task, category) in [
        ("collect", "retirements"),
        ("repair", "repairs"),
        ("retire", "retirements"),
    ] {
        assert!(
            actions
                .iter()
                .any(|a| a["task_id"] == task && a["category"] == category && a["sent"] == false),
            "{task}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
    }
    assert!(
        report["transitions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["task_id"] == "collect" && v["after_state"] == "awaiting-review")
    );
    assert!(
        report["transitions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["task_id"] == "repair" && v["after_state"] == "admitting")
    );
    assert_eq!(before, fs::read(temp.0.join("snapshot.sqlite3")).unwrap());
    assert!(
        actions
            .iter()
            .all(|a| a["sent"] == false && a["receipt"].is_null())
    );
    let changed=Command::new("python3.12").args(["-c",r#"
import sys,json
from pathlib import Path
from managed.tasks import Tasks
p=Tasks(Path(sys.argv[1])/'snapshot.sqlite3')
p.db.execute('INSERT OR REPLACE INTO pipeline_state VALUES(?,?)',('sandbox_pool',json.dumps([dict(sandbox_id='sbx_missing',workspace_id='ws_missing',state='active',agents_placed=0)])))
p.close()
"#]).arg(&temp.0).current_dir(engine()).output().unwrap();
    assert!(changed.status.success());
    let missing = tick(&temp.0, &[]);
    assert!(missing.status.success());
    let missing = parse(std::str::from_utf8(&missing.stdout).unwrap()).unwrap();
    assert!(
        missing["read_failures"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["stage"] == "advance")
    );
    assert!(
        !missing["actions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["stage"] == "advance")
    );
    assert!(
        !missing["transitions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["stage"] == "advance" && v["table"] == "tasks")
    );
}
