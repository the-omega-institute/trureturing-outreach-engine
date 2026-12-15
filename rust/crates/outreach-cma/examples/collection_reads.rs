//! Python-first read_agent_artifact scripts through the merged live adapter.
//! The transport is synthetic; sleeps are recorded rather than performed.
use outreach_canon::{Value, canonical, parse};
use outreach_cma::{
    Cma, Config,
    transport::{Credentials, Request, Response, TimePort, Transport},
};
use outreach_core::{
    array,
    cma::{Agents, Artifact},
    object, s, string,
};
use std::{
    collections::BTreeMap,
    io::{self, BufRead},
    sync::{Arc, Mutex},
    time::Duration,
};
#[derive(Clone)]
struct Script(
    Arc<Mutex<(Vec<Value>, usize)>>,
    Option<Duration>,
    Option<Duration>,
);
impl Script {
    fn call(&self, adapter: &str, method: &str, args: Vec<Value>) -> Value {
        let mut state = self.0.lock().unwrap();
        let entry = state.0[state.1].clone();
        state.1 += 1;
        assert_eq!(entry["adapter"], adapter);
        assert_eq!(entry["method"], method);
        assert_eq!(entry["args"], Value::Array(args));
        assert_eq!(entry["kwargs"], object([]));
        entry
    }
}
struct Wire {
    script: Script,
    artifact: Value,
    agent: String,
}
impl Transport for Wire {
    fn execute(&self, r: Request) -> outreach_cma::Result<Response> {
        assert_eq!(r.method, "GET");
        let value = if r.path == format!("/api/v1/agents/{}", self.agent) {
            object([("worktree", object([("path", string("/home"))]))])
        } else {
            assert_eq!(
                r.path,
                format!(
                    "/api/v1/agents/{}/files/content?path=deliverables%2Fevidence.txt&max_bytes={}",
                    self.agent, self.artifact["bytes"]
                )
            );
            let entry = self.script.call(
                "cma",
                "artifact",
                vec![
                    string(&self.agent),
                    self.artifact["agent_path"].clone(),
                    self.artifact["bytes"].clone(),
                    self.artifact["sha256"].clone(),
                ],
            );
            if entry.get("error").is_some() {
                return Ok(Response {
                    status: 409,
                    headers: BTreeMap::new(),
                    body: br#"{"code":"file_capacity"}"#.to_vec(),
                });
            }
            object([
                ("path", self.artifact["agent_path"].clone()),
                ("size_bytes", self.artifact["bytes"].clone()),
                ("sha256", self.artifact["sha256"].clone()),
                ("content_base64", entry["result"]["$bytes"].clone()),
            ])
        };
        Ok(Response {
            status: 200,
            headers: BTreeMap::new(),
            body: canonical(&value).unwrap().into_bytes(),
        })
    }
}
struct Key;
impl Credentials for Key {
    fn access_token(&self) -> outreach_cma::Result<Option<String>> {
        Ok(Some("synthetic-only".into()))
    }
}
impl TimePort for Script {
    fn monotonic(&self) -> f64 {
        0. // File-read scenarios script remaining budgets and do not poll the pool.
    }
    fn remaining(&self) -> Option<Duration> {
        self.2.or(self.1)
    }
    fn file_start_remaining(&self) -> Option<Duration> {
        self.1
    }
    fn sleep(&self, d: Duration) {
        self.call("runtime", "sleep", vec![d.as_secs().into()]);
    }
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use base64::Engine;
    let mut equal = 0;
    for line in io::stdin().lock().lines() {
        let c = parse(&line?)?;
        let script = Script(
            Arc::new(Mutex::new((array(&c["script"]).to_vec(), 0))),
            c["read_remaining"].as_f64().map(Duration::from_secs_f64),
            c["read_unit_remaining"]
                .as_f64()
                .map(Duration::from_secs_f64),
        );
        let a = c["artifact"].clone();
        let agent = s(&c["initial_rows"]["tasks"]["rows"][0]["data"]["agent_id"]).to_owned();
        let mut client = Cma::new(
            Config {
                token_base_url: "https://cma.example.invalid".into(),
                proxy_base_url: String::new(),
                base_override: None,
                service: "cma".into(),
                via_service: None,
                file_workers: 1,
            },
            Wire {
                script: script.clone(),
                artifact: a.clone(),
                agent: agent.clone(),
            },
            Key,
            script.clone(),
        )?;
        let actual = client.artifacts(
            &agent,
            &[Artifact {
                path: s(&a["agent_path"]).into(),
                bytes: a["bytes"].as_u64().unwrap(),
                sha256: s(&a["sha256"]).into(),
            }],
        );
        let actual = match actual {
            Ok(value) => {
                assert_eq!(value.len(), 1);
                object([(
                    "$bytes",
                    string(base64::engine::general_purpose::STANDARD.encode(&value[0])),
                )])
            }
            Err(e) if e.summary["type"] == "ArtifactDeferred" => Value::Null,
            Err(_) => return Err("artifact failed".into()),
        };
        assert_eq!(actual, c["expected_result"]);
        let state = script.0.lock().unwrap();
        assert_eq!(state.1, state.0.len());
        equal += 1;
    }
    println!(
        "{}",
        canonical(&object([
            ("equal", equal.into()),
            ("different", 0.into()),
            ("skipped", 0.into())
        ]))?
    );
    Ok(())
}
