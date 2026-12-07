use bytes::Bytes;
use normfs::{LocalPersistence, NormFS, NormFsSettings, UintN};
use std::time::Duration;

#[tokio::test]
async fn shutdown_reports_failed_handoff() {
    let temp = tempfile::TempDir::new().unwrap();
    let path = temp.path().to_path_buf();

    let mut settings = NormFsSettings::all_active();
    settings.mem_page_size = 256 * 1024;
    // Below one page, so every page that opens rotates the file.
    settings.wal_settings.max_file_size = 1024;
    // Not the default thousand: watch it give up, don't wait ten seconds.
    settings.wal_settings.flush_max_retries = 2;
    settings.wal_settings.flush_retry_delay = Duration::from_millis(1);

    let fs = NormFS::new(path.clone(), settings).await.unwrap();
    let queue = fs.resolve("torn");
    fs.ensure_queue_exists_for_write(&queue).await.unwrap();

    let wal_dir = queue.to_wal_dir(&path);
    let first = UintN::from(1u64).to_file_path(wal_dir.to_str().unwrap(), "wal");
    normfs_wal::fail_flushes(&first, u32::MAX);

    for i in 0..300u64 {
        fs.enqueue(
            &queue,
            Bytes::from(format!("r-{i:04}-{}", "x".repeat(1500))),
        )
        .await
        .unwrap();
    }

    let switch = fs.set_local_persistence(LocalPersistence::Store).await;
    assert!(switch.is_err(), "switch got {switch:?}");
    assert!(!fs.is_durable_through(&queue, 0));
    let shutdown = fs.close().await;
    normfs_wal::heal(&first);
    assert!(matches!(
        shutdown,
        Err(normfs::Error::Wal(normfs_wal::WalError::CloseIncomplete))
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while fs.close().await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn switch_requires_known_store_maximum() {
    let dir = tempfile::tempdir().unwrap();
    let mut settings = NormFsSettings::all_active();
    settings.system_queue = false;
    settings.queue_settings = settings
        .queue_settings
        .with_default_persist(normfs::Persist::STORE);
    let fs = NormFS::new(dir.path().to_path_buf(), settings)
        .await
        .unwrap();
    let queue = fs.resolve("q");
    fs.ensure_queue_exists_for_write(&queue).await.unwrap();
    fs.enqueue(&queue, Bytes::from_static(b"first"))
        .await
        .unwrap();
    fs.flush_queue(&queue).await.unwrap();
    let store = queue.to_store_dir(dir.path());
    let saved = dir.path().join("saved");
    std::fs::rename(&store, &saved).unwrap();
    std::fs::write(&store, b"temporarily inaccessible").unwrap();
    let switch = fs.set_local_persistence(LocalPersistence::WalStore).await;
    std::fs::remove_file(&store).unwrap();
    std::fs::rename(&saved, &store).unwrap();
    let wal_one = UintN::one().to_file_path(queue.to_wal_dir(dir.path()).to_str().unwrap(), "wal");
    assert!(switch.is_err(), "switch={switch:?}");
    assert!(!wal_one.exists());
    fs.ensure_queue_exists_for_write(&queue).await.unwrap();
    let next = fs
        .enqueue(&queue, Bytes::from_static(b"second"))
        .await
        .unwrap();
    assert_eq!(next, UintN::one());
    assert!(!wal_one.exists());
    fs.close().await.unwrap();
}

#[tokio::test]
async fn unrelated_queue_remains_writable_while_a_switch_waits_for_a_flush() {
    use normfs::{Persist, QueueConfig, QueueSettings};
    let dir = tempfile::tempdir().unwrap();
    let mut settings = NormFsSettings::all_active();
    settings.system_queue = false;
    let mut store = QueueConfig::active();
    store.persist = Persist::STORE;
    let mut ram = store;
    ram.persist = Persist::MEMORY;
    settings.queue_settings =
        QueueSettings::new(vec![("**/independent".into(), ram)], store).unwrap();
    let fs = NormFS::new(dir.path().to_path_buf(), settings)
        .await
        .unwrap();
    let q = fs.resolve("blocked");
    let other = fs.resolve("independent");
    fs.ensure_queue_exists_for_write(&q).await.unwrap();
    fs.ensure_queue_exists_for_write(&other).await.unwrap();
    fs.enqueue(&q, Bytes::from_static(b"record")).await.unwrap();
    let target = q.to_store_dir(dir.path());
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::write(&target, b"temporarily unavailable").unwrap();
    let flush = fs.flush_queue(&q);
    tokio::pin!(flush);
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut flush)
        .await
        .is_err());
    let switch = fs.set_local_persistence(LocalPersistence::WalStore);
    tokio::pin!(switch);
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut switch)
        .await
        .is_err());
    let unrelated = tokio::time::timeout(
        Duration::from_millis(150),
        fs.enqueue(&other, Bytes::from_static(b"independent")),
    )
    .await;
    std::fs::remove_file(&target).unwrap();
    assert_eq!(unrelated.unwrap().unwrap(), UintN::from(0u64));
    assert_eq!(
        fs.try_enqueue(&other, Bytes::from_static(b"try")).unwrap(),
        UintN::one()
    );
    flush.await.unwrap();
    switch.await.unwrap();
    fs.close().await.unwrap();
}
