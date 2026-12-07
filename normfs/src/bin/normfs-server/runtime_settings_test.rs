use normfs::LocalPersistence;

use super::{parse, RuntimeSettings};

#[test]
fn accepts_both_modes_and_the_cli_size_units() {
    assert_eq!(
        parse(
            "# Local retention\nmax-queue-disk-size = 1.5GiB\npersist = store\n",
            1
        )
        .unwrap(),
        RuntimeSettings {
            disk_limit: Some(1610612736),
            persistence: LocalPersistence::Store,
        }
    );
    assert_eq!(
        parse("persist=wal-store\nmax-queue-disk-size=unlimited\n", 1).unwrap(),
        RuntimeSettings {
            disk_limit: None,
            persistence: LocalPersistence::WalStore,
        }
    );
}

#[test]
fn rejects_partial_invalid_and_duplicate_configurations() {
    for input in [
        "persist=store",
        "max-queue-disk-size=unlimited",
        "max-queue-disk-size=1\npersist=store",
        "max-queue-disk-size=2\npersist=memory",
        "max-queue-disk-size=2\npersist=store\npersist=wal-store",
        "max-queue-disk-size=2\npersist=store\nextra=true",
    ] {
        assert!(parse(input, 2).is_err(), "{input}");
    }
}

#[tokio::test]
async fn the_watcher_updates_an_open_queue_from_a_replaced_file() {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use normfs::{NormFS, NormFsSettings, Persist};

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("runtime.conf");
    std::fs::write(&path, "max-queue-disk-size=unlimited\npersist=wal-store\n").unwrap();
    let settings = NormFsSettings {
        system_queue: false,
        ..NormFsSettings::all_active()
    };
    let minimum = settings.wal_settings.max_file_size as u64 * 3;
    let fs = Arc::new(
        NormFS::new(root.path().join("data"), settings)
            .await
            .unwrap(),
    );
    let queue = fs.resolve("live");
    fs.ensure_queue_exists_for_write(&queue).await.unwrap();
    fs.enqueue(&queue, Bytes::from_static(b"before reload"))
        .await
        .unwrap();

    let initial = super::RuntimeSettings::load(&path, minimum).await.unwrap();
    let watcher = tokio::spawn(super::watch(path.clone(), minimum, fs.clone(), initial));
    let replacement = root.path().join("replacement.conf");
    std::fs::write(
        &replacement,
        format!("max-queue-disk-size={minimum}\npersist=store\n"),
    )
    .unwrap();
    std::fs::rename(replacement, path).unwrap();

    tokio::time::timeout(Duration::from_secs(8), async {
        while fs.max_disk_usage_per_queue().await != Some(minimum) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fs.default_persistence(), Persist::STORE);
    let id = fs
        .enqueue(&queue, Bytes::from_static(b"after reload"))
        .await
        .unwrap();
    assert_eq!(id.to_u64().unwrap(), 1);
    fs.flush_queue(&queue).await.unwrap();
    assert!(fs.is_durable_through(&queue, 1));
    watcher.abort();
    fs.close().await.unwrap();
}
