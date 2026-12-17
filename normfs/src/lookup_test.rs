use bytes::Bytes;
use normfs_fs::{Fs, FsConfig};
use normfs_wal::WalStore;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use uintn::UintN;

use crate::lookup::{last_local_file, local_file_ends};
use crate::{NormFS, NormFsSettings, ReadPosition};

#[tokio::test]
async fn closing_file_migrates_while_recovery_is_looking_for_it() {
    timeout(Duration::from_secs(15), async {
        let dir = tempfile::tempdir().unwrap();
        let fs = NormFS::new(dir.path().to_owned(), NormFsSettings::default())
            .await
            .unwrap();
        let queue = fs.resolve("video");
        let file = UintN::one();
        fs.ensure_queue_exists_for_write(&queue).await.unwrap();
        for n in 0..3 {
            fs.enqueue(&queue, Bytes::from(vec![n])).await.unwrap();
        }
        fs.flush_queue(&queue).await.unwrap();
        assert_eq!(fs.store.get_last_file_id(&queue).await.unwrap(), None);

        // Hold only the recovering reader's WAL executor. The real archiver
        // is free to publish the store file and unlink the WAL during the read.
        let io = Fs::new(FsConfig {
            threads: 1,
            ..Default::default()
        })
        .unwrap();
        let reader = WalStore::with_fs(
            dir.path(),
            mpsc::unbounded_channel().0,
            mpsc::unbounded_channel().0,
            io.clone(),
        );
        let (ready, waiting) = oneshot::channel();
        let (resume, paused) = oneshot::channel();
        let blocker = tokio::spawn(async move {
            io.run_blocking(move || {
                ready.send(()).unwrap();
                let _ = paused.blocking_recv();
                Ok(())
            })
            .await
            .unwrap()
        });
        waiting.await.unwrap();
        let latest = last_local_file(&queue, &reader, &fs.store);
        let ends = local_file_ends(&queue, &file, &reader, &fs.store);
        tokio::pin!(latest, ends);
        tokio::select! {
            biased;
            _ = &mut latest => panic!("file lookup bypassed the WAL"),
            _ = &mut ends => panic!("entry lookup bypassed the WAL"),
            _ = std::future::ready(()) => {}
        }
        fs.close_queue(&queue).await.unwrap();
        while fs.wal.get_last_file_id(&queue).await.unwrap().is_some() {
            tokio::task::yield_now().await;
        }
        resume.send(()).unwrap();
        blocker.await.unwrap();
        assert_eq!(latest.await.unwrap(), Some(file.clone()));
        let (wal, store) = ends.await;
        assert_eq!(wal.unwrap(), None);
        assert_eq!(store.unwrap(), Some(UintN::from(2u64)));

        fs.ensure_queue_exists_for_write(&queue).await.unwrap();
        let next = fs.enqueue(&queue, Bytes::from_static(&[3])).await.unwrap();
        assert_eq!(next, UintN::from(3u64));
        fs.close_queue(&queue).await.unwrap();
        fs.ensure_queue_exists_for_read(&queue).await.unwrap();
        let (tx, mut rx) = mpsc::channel(4);
        fs.read(&queue, ReadPosition::Absolute(UintN::zero()), 4, 1, tx)
            .await
            .unwrap();
        for n in 0u8..4 {
            let entry = rx.recv().await.unwrap();
            assert_eq!(entry.id, UintN::from(u64::from(n)));
            assert_eq!(entry.data.as_ref(), &[n]);
        }
        fs.close().await.unwrap();
    })
    .await
    .unwrap();
}
