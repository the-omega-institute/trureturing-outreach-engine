use crate::{error, io_error};
use outreach_core::mathesis_delivery::StageResult;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
static NEXT: AtomicU64 = AtomicU64::new(0);

/// No wall clock/randomness; exclusive creation and 0700 protect temporary data.
pub(crate) struct Scratch(PathBuf);
impl Scratch {
    pub fn new(parent: &Path) -> StageResult<Self> {
        for _ in 0..1024 {
            let path = parent.join(format!(
                "outreach-live-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(io_error(e)),
            }
        }
        Err(error(
            "OSError",
            "Cannot allocate private adapter workspace",
        ))
    }
    pub fn path(&self) -> &Path {
        &self.0
    }
    pub fn write(&self, name: &str, bytes: &[u8]) -> StageResult<PathBuf> {
        use std::io::Write;
        let path = self.0.join(name);
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .map_err(io_error)?;
        file.write_all(bytes).map_err(io_error)?;
        Ok(path)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
