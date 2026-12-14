//! The clients' API keys: the files of a mounted Secret, one per client
//! (the file name is the client). The kubelet updates the files when the
//! Secret changes, so they're read again every interval: a removed or
//! expired client's key stops working without a restart.

use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio_util::sync::CancellationToken;

/// A client's key, kept as its sha256 so a lookup doesn't depend on the
/// key's bytes (compared in constant time below).
struct KeyEntry {
    hash: [u8; 32],
    client: String,
}

pub struct Keys {
    dir: PathBuf,
    entries: RwLock<Vec<KeyEntry>>,
}

fn hash(key: &str) -> [u8; 32] {
    Sha256::digest(key.as_bytes()).into()
}

impl Keys {
    /// Reads dir once; watch keeps it current.
    pub fn new(dir: impl Into<PathBuf>) -> std::io::Result<Keys> {
        let keys = Keys { dir: dir.into(), entries: RwLock::default() };
        keys.reload()?;
        Ok(keys)
    }

    pub fn reload(&self) -> std::io::Result<()> {
        let mut entries = vec![];
        for file in std::fs::read_dir(&self.dir)? {
            let file = file?;
            let name = file.file_name().to_string_lossy().into_owned();
            // A Secret volume's own entries (..data, ..2026_...) start with a dot.
            if name.starts_with('.') || file.path().is_dir() {
                continue;
            }
            let Ok(raw) = std::fs::read_to_string(file.path()) else { continue };
            let key = raw.trim();
            if !key.is_empty() {
                entries.push(KeyEntry { hash: hash(key), client: name });
            }
        }
        *self.entries.write().unwrap() = entries;
        Ok(())
    }

    /// Reloads the keys every interval until stop; a failed reload keeps
    /// the keys it had.
    pub async fn watch(self: Arc<Self>, interval: Duration, stop: CancellationToken) {
        let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = ticker.tick() => {
                    if let Err(e) = self.reload() {
                        tracing::warn!(error = %e, "reading keys");
                    }
                }
            }
        }
    }

    /// The client a key belongs to, None for none.
    pub fn client(&self, key: &str) -> Option<String> {
        let wanted = hash(key);
        let entries = self.entries.read().unwrap();
        let mut found = None;
        // Every entry is compared, also after a match: the time taken
        // doesn't tell which key matched.
        for entry in entries.iter() {
            if bool::from(entry.hash.ct_eq(&wanted)) {
                found = Some(entry.client.clone());
            }
        }
        found
    }

    /// The number of clients with a key.
    pub fn len(&self) -> usize {
        self.entries.read().unwrap().len()
    }
}
