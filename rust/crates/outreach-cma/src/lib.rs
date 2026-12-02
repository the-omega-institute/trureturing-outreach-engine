//! Live CMA boundary. No production command or ledger writer is enabled here.
#![forbid(unsafe_code)]
mod client;
mod error;
mod files;
mod retirement;
pub mod transport;
pub use client::{Cma, Config};
pub use error::{Error, ProblemKind, Result};

#[cfg(test)]
mod tests;
