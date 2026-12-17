//! What was accepted is on disk in the order it was accepted.
//!
//! V1 stores no entry id. The reader derives one from position — the file
//! header's `num_entries_before` plus the index of the entry within the file —
//! so the byte order in a WAL file *is* the id order. Two records swapped there
//! are not one record out of place: every entry from that point on answers to
//! the wrong id, permanently, and nothing reports an error.
//!
//! These tests therefore assert the sequence twice. Once through the reader,
//! which is what a client sees, and once by decoding the WAL files directly,
//! which is what is actually on disk. A reader that reconstructs the right
//! answer from the wrong bytes would pass the first and fail the second.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use normfs::{NormFS, NormFsSettings, ReadPosition};
use normfs_crypto::CryptoContext;
use normfs_fs::{Fs, Scan, ScanResult};
use normfs_store::PersistStore;
use normfs_types::QueueId;
use normfs_wal::{WalEntryV1, WalHeaderV1, WalStore};
use tokio::sync::mpsc;
use uintn::UintN;

/// A payload whose first bytes name the record, so a swap is visible in the
/// bytes rather than only in the count.
fn payload(i: usize, size: usize) -> Bytes {
    let mut v = vec![0u8; size];
    let tag = format!("record-{i:06}-");
    let tag = tag.as_bytes();
    let n = tag.len().min(size);
    v[..n].copy_from_slice(&tag[..n]);
    Bytes::from(v)
}

/// Sizes chosen to cross every boundary the write path has: well inside a page,
/// most of the way across one, and larger than the file it has to go in.
///
/// Nothing here exceeds a page: a record that does is refused before it is
/// given an id, and `a_record_larger_than_a_page_is_refused` covers that.
fn size_for(i: usize) -> usize {
    match i % 7 {
        0..=3 => 512,
        4 => 8 * 1024,
        5 => 200 * 1024, // most of a 256 KiB page
        _ => 160 * 1024, // larger than max_file_size below
    }
}

/// The archiver publishes a sealed file before unlinking its WAL. After close
/// either tier may hold a rotation, and the same file may appear in both.
async fn check_disk_order(
    path: &std::path::Path,
    queue: &QueueId,
    count: usize,
    expected: impl Fn(usize) -> Bytes,
) -> usize {
    let fs = Fs::new(Default::default()).unwrap();
    let (written, _) = mpsc::unbounded_channel();
    let (complete, _) = mpsc::unbounded_channel();
    let wal = WalStore::with_fs(path, written.clone(), complete, fs.clone());
    let store = PersistStore::new(
        path,
        Default::default(),
        Arc::new(CryptoContext::open(path).unwrap()),
        Arc::new(wal),
        fs.clone(),
        written,
    );

    let mut files = BTreeMap::new();
    if let ScanResult::All(ids) = fs
        .scan_ids(&queue.to_wal_dir(path), "wal", Scan::All)
        .await
        .unwrap()
    {
        for id in ids {
            let bytes = fs.read_whole(&queue.to_wal_path(path, &id)).await.unwrap();
            files.insert(id, bytes);
        }
    }
    if let ScanResult::All(ids) = fs
        .scan_ids(&queue.to_store_dir(path), "store", Scan::All)
        .await
        .unwrap()
    {
        for id in ids {
            let sealed = fs
                .read_whole(&queue.to_store_path(path, &id))
                .await
                .unwrap();
            let bytes = store.extract_wal_bytes(queue, &id, sealed, true).unwrap();
            if let Some(wal) = files.insert(id.clone(), bytes.clone()) {
                assert!(wal == bytes, "store and WAL disagree for file {id}");
            }
        }
    }

    let mut seen = 0;
    let mut nonempty = 0;
    for (file_id, bytes) in files {
        let (header, mut at) = WalHeaderV1::from_bytes(&bytes).unwrap();
        let mut index = 0;
        while at < bytes.len() {
            let (entry, id, used) =
                WalEntryV1::iter_next(&bytes[at..], header.num_entries_before, index).unwrap();
            assert_eq!(id, seen as u64, "out of order in file {file_id}");
            assert!(
                entry.record == expected(seen),
                "wrong payload for id {id} in file {file_id}"
            );
            at += used;
            index += 1;
            seen += 1;
        }
        if index > 0 {
            nonempty += 1;
        }
    }
    assert_eq!(seen, count, "every accepted record must be on disk");
    nonempty
}

fn settings() -> NormFsSettings {
    let mut settings = NormFsSettings::all_active();
    // Pinned rather than inherited. The page size is the record cap and the
    // granularity a file ends at, so a test about size classes and file
    // boundaries has to fix it: the default is chosen for production and moves
    // when the benchmarks say it should.
    settings.mem_page_size = 256 * 1024;
    // Small enough that the queue rotates files several times over the run, so
    // the boundary between files is exercised rather than assumed away -- and
    // below the page size, so a record can be larger than its whole file.
    settings.wal_settings.max_file_size = 128 * 1024;
    settings.wal_settings.write_interval = Duration::from_millis(20);
    settings.max_memory_usage = 8 * 1024 * 1024;
    settings
}

/// Records of every size class, written from several tasks at once, with a
/// reader following along. What comes back must be what went in, in order.
#[tokio::test]
async fn what_was_accepted_is_on_disk_in_the_order_it_was_accepted() {
    const COUNT: usize = 280;
    const WRITERS: usize = 4;

    let temp = tempfile::TempDir::new().unwrap();
    let path = temp.path().to_path_buf();

    let expected = {
        let fs = Arc::new(NormFS::new(path.clone(), settings()).await.unwrap());
        let queue = fs.resolve("ordered");
        fs.ensure_queue_exists_for_write(&queue).await.unwrap();

        // Somebody reading while the writing happens, so the pins a read takes
        // are in play rather than absent.
        let follower = {
            let fs = Arc::clone(&fs);
            let queue = queue.clone();
            tokio::spawn(async move {
                let (tx, mut rx) = mpsc::channel(64);
                let _ = fs
                    .read(&queue, ReadPosition::Absolute(UintN::zero()), 64, 1, tx)
                    .await;
                let mut seen = 0usize;
                while rx.recv().await.is_some() {
                    seen += 1;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                seen
            })
        };

        // Several tasks appending at once. Each holds the id it was given, so
        // the expected payload for every id is known however they interleaved.
        let mut tasks = Vec::new();
        for w in 0..WRITERS {
            let fs = Arc::clone(&fs);
            let queue = queue.clone();
            tasks.push(tokio::spawn(async move {
                let mut mine: Vec<(UintN, usize)> = Vec::new();
                let mut i = w;
                while i < COUNT {
                    let id = fs.enqueue(&queue, payload(i, size_for(i))).await.unwrap();
                    mine.push((id, i));
                    i += WRITERS;
                }
                mine
            }));
        }

        let mut expected: BTreeMap<UintN, usize> = BTreeMap::new();
        for task in tasks {
            for (id, i) in task.await.unwrap() {
                assert!(
                    expected.insert(id.clone(), i).is_none(),
                    "id {id} was handed to two records"
                );
            }
        }
        assert_eq!(expected.len(), COUNT, "every record must get an id");
        for (n, id) in expected.keys().enumerate() {
            assert_eq!(*id, UintN::from(n as u64), "ids must be dense from zero");
        }

        follower.abort();
        if let Err(err) = follower.await {
            assert!(err.is_cancelled(), "reader failed: {err}");
        }
        fs.close().await.unwrap();

        let files = check_disk_order(&path, &queue, COUNT, |n| {
            let i = expected[&UintN::from(n as u64)];
            payload(i, size_for(i))
        })
        .await;
        assert!(files > 1, "the test must cross a file boundary");
        expected
    };

    // And through the reader, from a fresh instance, which is what a client
    // sees after a restart.
    let fs = NormFS::new(path, settings()).await.unwrap();
    let queue = fs.resolve("ordered");
    fs.ensure_queue_exists_for_write(&queue).await.unwrap();

    let (tx, mut rx) = mpsc::channel(COUNT + 16);
    fs.read(
        &queue,
        ReadPosition::Absolute(UintN::zero()),
        COUNT as u64,
        1,
        tx,
    )
    .await
    .unwrap();

    let mut got = Vec::with_capacity(COUNT);
    while got.len() < COUNT {
        match tokio::time::timeout(Duration::from_secs(20), rx.recv()).await {
            Ok(Some(entry)) => got.push(entry),
            _ => break,
        }
    }
    assert_eq!(
        got.len(),
        COUNT,
        "every record must read back after a restart"
    );
    for (n, entry) in got.iter().enumerate() {
        let id = UintN::from(n as u64);
        assert_eq!(entry.id, id);
        // Which record took which id is what the writers reported; the ids run
        // dense from zero, but four tasks were appending so id n is not
        // record n.
        let i = expected[&id];
        assert_eq!(
            entry.data,
            payload(i, size_for(i)),
            "the entry answering to {id} after a restart carries another record's payload"
        );
    }

    fs.close().await.unwrap();
}

/// A record that fills most of a page keeps its place among small ones.
///
/// Every other end-to-end order test uses records of one size class. A record
/// wide enough to open a page of its own moves the file boundary around it, and
/// V1 numbers entries by position, so one landing out of place is not one
/// record misfiled but every record after it answering to the wrong id.
#[tokio::test]
async fn a_wide_record_keeps_its_place_among_ordinary_ones() {
    const COUNT: usize = 60;

    let temp = tempfile::TempDir::new().unwrap();
    let path = temp.path().to_path_buf();
    let mut settings = settings();
    // One file, so this is about order within a file rather than between files.
    settings.wal_settings.max_file_size = 512 * 1024 * 1024;

    let fs = NormFS::new(path.clone(), settings).await.unwrap();
    let queue = fs.resolve("mixed");
    fs.ensure_queue_exists_for_write(&queue).await.unwrap();

    let record = |i: usize| payload(i, if i % 3 == 2 { 200 * 1024 } else { 256 });
    for i in 0..COUNT {
        let id = fs.enqueue(&queue, record(i)).await.unwrap();
        assert_eq!(id, UintN::from(i as u64));
    }
    fs.close().await.unwrap();

    let files = check_disk_order(&path, &queue, COUNT, record).await;
    assert_eq!(files, 1, "the test must stay within one file");
}

/// A record too large for a page is refused before it takes an id.
///
/// The refusal has to happen here, before the id. Once an id is taken there is
/// no good answer left: the record reaches no file while every id after it
/// keeps counting, and V1 derives entry ids from position, so the result is not
/// one missing record but every later record answering to the wrong id.
#[tokio::test]
async fn a_record_larger_than_a_page_is_refused() {
    let temp = tempfile::TempDir::new().unwrap();
    let settings = settings();
    let page = settings.mem_page_size;
    let fs = NormFS::new(temp.path().to_path_buf(), settings)
        .await
        .unwrap();
    let queue = fs.resolve("bounded");
    fs.ensure_queue_exists_for_write(&queue).await.unwrap();

    for size in [page, page + 1, page * 2] {
        let refused = fs.enqueue(&queue, Bytes::from(vec![0u8; size])).await;
        assert!(
            matches!(refused, Err(normfs::Error::RecordTooLarge(_))),
            "a record of {size} bytes against a {page} byte page: got {refused:?}"
        );
    }

    // The widest record that does fit is accepted, and takes the first id --
    // so none of the refusals above consumed one.
    let cap = normfs_wal::max_record_len(page);
    let id = fs
        .enqueue(&queue, Bytes::from(vec![1u8; cap]))
        .await
        .unwrap();
    assert_eq!(id, UintN::zero(), "a refused record must consume no id");
    fs.close().await.unwrap();
}

/// A record wider than the configured memory total is refused, and consumes
/// no id.
///
/// It is the page cap that refuses it: `MemoryBelowFloor` makes the page
/// bound the narrower of `check_framable`'s two in every constructible
/// instance, so no test can isolate the memory bound. This one pins the
/// user-visible property.
#[tokio::test]
async fn a_record_wider_than_the_memory_bound_is_refused() {
    let temp = tempfile::TempDir::new().unwrap();
    let mut settings = settings();
    settings.max_memory_usage = 4 * 1024 * 1024;
    settings.mem_page_size = 2 * 1024 * 1024;
    let bound = settings.max_memory_usage;
    let fs = NormFS::new(temp.path().to_path_buf(), settings)
        .await
        .unwrap();
    let queue = fs.resolve("bounded");
    fs.ensure_queue_exists_for_write(&queue).await.unwrap();

    let too_wide = Bytes::from(vec![0u8; bound + 1]);
    let refused = fs.enqueue(&queue, too_wide).await;
    assert!(
        matches!(refused, Err(normfs::Error::RecordTooLarge(_))),
        "got {refused:?}"
    );

    // The sequence is untouched: the next record gets the first id.
    let id = fs
        .enqueue(&queue, Bytes::from_static(b"fits"))
        .await
        .unwrap();
    assert_eq!(id, UintN::zero());
    fs.close().await.unwrap();
}
