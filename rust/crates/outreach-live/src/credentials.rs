//! Hosted identity selection mirrors managed/mathesis_delivery.py:507–509.
use crate::{check, error};
use outreach_core::mathesis_delivery::StageResult;

/// Tokens have no Debug/Display implementation and never enter argv or logs.
pub struct Secret(String);
impl Secret {
    pub fn new(value: String) -> StageResult<Self> {
        check(
            !value.is_empty() && !value.contains(['\r', '\n', '\0']),
            "GateError",
            "A supported ordinary submitting identity is required",
        )?;
        Ok(Self(value))
    }
    pub(crate) fn expose(&self) -> &str {
        &self.0
    }
}
pub trait Credentials {
    fn mathesis(&mut self) -> StageResult<Secret>;
    /// gh otherwise uses its existing authenticated environment, as Python does.
    fn github(&mut self) -> StageResult<Option<Secret>> {
        Ok(None)
    }
}
pub struct Environment;
impl Credentials for Environment {
    fn mathesis(&mut self) -> StageResult<Secret> {
        ["MATHESIS_ACCESS_TOKEN", "CMA_ACCESS_TOKEN"]
            .into_iter()
            .filter_map(|name| std::env::var(name).ok())
            .find(|v| !v.is_empty())
            .ok_or_else(|| error("GateError", "A supported Mathesis access token is required"))
            .and_then(Secret::new)
    }
}
