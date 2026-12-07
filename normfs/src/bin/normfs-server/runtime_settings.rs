use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use normfs::{LocalPersistence, NormFS};

use super::size::parse_bytes;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RuntimeSettings {
    pub disk_limit: Option<u64>,
    pub persistence: LocalPersistence,
}

impl RuntimeSettings {
    pub async fn load(path: &Path, minimum: u64) -> io::Result<Self> {
        let contents = tokio::fs::read_to_string(path).await?;
        parse(&contents, minimum).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }

    async fn apply(self, fs: &NormFS) -> Result<(), normfs::Error> {
        fs.set_local_persistence(self.persistence).await?;
        fs.set_max_disk_usage_per_queue(self.disk_limit).await
    }
}

fn parse(contents: &str, minimum: u64) -> Result<RuntimeSettings, String> {
    let mut disk_limit = None;
    let mut persistence = None;
    for (index, line) in contents.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, value) = line
            .split_once('=')
            .ok_or_else(|| format!("line {} must be in key=value form", index + 1))?;
        let (key, value) = (key.trim(), value.trim());
        match key {
            "max-queue-disk-size" if disk_limit.is_none() => {
                let limit = if value == "unlimited" {
                    None
                } else {
                    let bytes = parse_bytes(value).map_err(|e| format!("{key}: {e}"))?;
                    if bytes < minimum {
                        return Err(format!("{key} must be at least {minimum} bytes"));
                    }
                    Some(bytes)
                };
                disk_limit = Some(limit);
            }
            "persist" if persistence.is_none() => {
                persistence = Some(match value {
                    "wal-store" => LocalPersistence::WalStore,
                    "store" => LocalPersistence::Store,
                    _ => return Err("persist must be wal-store or store".into()),
                });
            }
            "max-queue-disk-size" | "persist" => return Err(format!("duplicate setting {key}")),
            _ => return Err(format!("unknown setting {key}")),
        }
    }

    Ok(RuntimeSettings {
        disk_limit: disk_limit.ok_or("missing max-queue-disk-size")?,
        persistence: persistence.ok_or("missing persist")?,
    })
}

pub(super) async fn watch(path: PathBuf, minimum: u64, fs: Arc<NormFS>, initial: RuntimeSettings) {
    let mut applied = Some(initial);
    let mut last_error = None;
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let error = match RuntimeSettings::load(&path, minimum).await {
            Ok(settings) if applied == Some(settings) => None,
            Ok(settings) => match settings.apply(&fs).await {
                Ok(()) => {
                    applied = Some(settings);
                    log::info!(
                        "Applied runtime settings from {}: {settings:?}",
                        path.display()
                    );
                    None
                }
                Err(error) => {
                    applied = None;
                    Some(error.to_string())
                }
            },
            Err(error) => Some(error.to_string()),
        };

        if error != last_error {
            if let Some(error) = &error {
                log::warn!("Runtime settings {}: {error}", path.display());
            }
            last_error = error;
        }
    }
}

#[cfg(test)]
#[path = "runtime_settings_test.rs"]
mod runtime_settings_test;
