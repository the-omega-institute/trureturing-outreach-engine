//! Agent lifecycle boundary. Creation/admission orchestration has not cut over;
//! these typed intents preserve its original request bodies and operation keys.
use crate::{mathesis_delivery::StageResult, persistence::Persisted};
use outreach_canon::Value;

pub struct CreateIntent {
    pub body: Value,
    pub key: String,
}
pub struct MessageIntent {
    pub agent: String,
    pub prompt: Value,
    pub key: String,
}
pub struct ControlIntent {
    pub agent: String,
    pub response: String,
    pub body: Value,
    pub key: String,
}
pub struct AgentIntent {
    pub agent: String,
    pub key: String,
}
pub struct RetireIntent {
    pub agent: String,
    pub key: String,
    pub owned_sandbox: Option<String>,
    pub sweep_owned: bool,
    pub task_ids: std::collections::BTreeSet<String>,
    pub previous: Value,
    pub now: Value,
}
#[derive(Clone)]
pub struct Artifact {
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
}
/// There was no Agent transport port in the pure core. Every new write uses
/// the same sealed save capability as pool and publication operations.
///
/// ```compile_fail
/// use outreach_core::cma::{Agents, CreateIntent};
/// fn bypass(client: &mut impl Agents, intent: CreateIntent) {
///     client.create(intent);
/// }
/// ```
pub trait Agents {
    fn create(&mut self, intent: Persisted<CreateIntent>) -> StageResult<Value>;
    fn message(&mut self, intent: Persisted<MessageIntent>) -> StageResult<Value>;
    fn control(&mut self, intent: Persisted<ControlIntent>) -> StageResult<Value>;
    fn stop(&mut self, intent: Persisted<AgentIntent>) -> StageResult<Value>;
    fn delete(&mut self, intent: Persisted<AgentIntent>) -> StageResult<Value>;
    fn retire(&mut self, intent: Persisted<RetireIntent>) -> StageResult<Value>;
    /// One observation of the original operation; never wait or create anew.
    fn operation(&mut self, operation: &str) -> StageResult<Value>;
    fn agent(&mut self, agent: &str) -> StageResult<Value>;
    fn response(&mut self, response: &str) -> StageResult<Value>;
    fn controls(&mut self, agent: &str, response: &str) -> StageResult<Value>;
    fn artifacts(&mut self, agent: &str, artifacts: &[Artifact]) -> StageResult<Vec<Vec<u8>>>;
}
