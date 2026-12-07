use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use normfs::{
    BearerSettings, CloudSettings, NormFS, NormFsSettings, Persist, QueueSettings, ReadPosition,
    S3Settings,
};
use normfs_wal::WalSettings;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use uintn::UintN;

#[derive(Default)]
struct Objects {
    files: Mutex<BTreeMap<String, Bytes>>,
    reject_store_put: AtomicBool,
    store_put_rejected: tokio::sync::Notify,
}

struct Bucket {
    base: String,
    objects: Arc<Objects>,
    task: JoinHandle<()>,
}

impl Drop for Bucket {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Bucket {
    async fn start(conditional: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/", listener.local_addr().unwrap());
        let objects = Arc::new(Objects::default());
        let stored = objects.clone();
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let objects = stored.clone();
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |request| {
                                respond(request, objects.clone(), conditional)
                            }),
                        )
                        .await;
                });
            }
        });
        Self {
            base,
            objects,
            task,
        }
    }

    fn bearer(&self) -> CloudSettings {
        BearerSettings {
            endpoint: format!("{}bucket/", self.base),
            token: "fixture-token".into(),
            prefix: String::new(),
        }
        .into()
    }

    fn s3(&self) -> CloudSettings {
        S3Settings {
            endpoint: self.base.clone(),
            bucket: "bucket".into(),
            region: "us-east-1".into(),
            access_key: "fixture-access".into(),
            secret_key: "fixture-secret".into(),
            prefix: String::new(),
        }
        .into()
    }

    fn contains(&self, key: &str) -> bool {
        self.objects.files.lock().unwrap().contains_key(key)
    }

    async fn wait_for_file(&self, key: &str) {
        tokio::time::timeout(Duration::from_secs(8), async {
            while !self.contains(key) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing store object {key}"));
    }
}

async fn respond(
    request: Request<Incoming>,
    objects: Arc<Objects>,
    conditional: bool,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let reply = |status, data| {
        let mut response = Response::new(Full::new(data));
        *response.status_mut() = status;
        response
    };
    let (request, body) = request.into_parts();
    let key = request
        .uri
        .path()
        .strip_prefix("/bucket")
        .unwrap()
        .trim_start_matches('/');
    let query: BTreeMap<_, _> =
        url::form_urlencoded::parse(request.uri.query().unwrap_or("").as_bytes()).collect();
    let response = match request.method {
        Method::PUT => {
            let body = body.collect().await.unwrap().to_bytes();
            if key.ends_with(".store") && objects.reject_store_put.load(Ordering::Acquire) {
                objects.store_put_rejected.notify_one();
                return Ok(reply(StatusCode::SERVICE_UNAVAILABLE, Bytes::new()));
            }
            let mut objects = objects.files.lock().unwrap();
            if conditional
                && request
                    .headers
                    .get("if-none-match")
                    .is_some_and(|value| value == "*")
                && objects.contains_key(key)
            {
                reply(StatusCode::PRECONDITION_FAILED, Bytes::new())
            } else {
                objects.insert(key.into(), body);
                reply(StatusCode::OK, Bytes::new())
            }
        }
        Method::GET if query.contains_key("list-type") => {
            let prefix = query.get("prefix").map_or("", |prefix| prefix.as_ref());
            let objects = objects.files.lock().unwrap();
            let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
            for (name, data) in objects.range(prefix.to_string()..) {
                if !name.starts_with(prefix) {
                    break;
                }
                xml.push_str(&format!(
                    "<Contents><Key>{name}</Key><Size>{}</Size></Contents>",
                    data.len()
                ));
            }
            xml.push_str("</ListBucketResult>");
            reply(StatusCode::OK, Bytes::from(xml))
        }
        Method::HEAD | Method::GET => {
            let objects = objects.files.lock().unwrap();
            if let Some(data) = objects.get(key) {
                if request.method == Method::HEAD {
                    let mut response = reply(StatusCode::OK, Bytes::new());
                    response
                        .headers_mut()
                        .insert("content-length", data.len().into());
                    response
                } else {
                    reply(StatusCode::OK, data.clone())
                }
            } else {
                reply(StatusCode::NOT_FOUND, Bytes::new())
            }
        }
        _ => reply(StatusCode::METHOD_NOT_ALLOWED, Bytes::new()),
    };
    Ok(response)
}

#[tokio::test]
async fn already_open_store_queue_follows_the_validated_destination() {
    check_live_offload(Persist::STORE).await;
}

#[tokio::test]
async fn already_open_wal_queue_follows_the_validated_destination() {
    check_live_offload(Persist::WAL_STORE).await;
}

#[tokio::test]
async fn direct_queue_keeps_an_attempted_file_on_its_original_destination() {
    let first = Bucket::start(true).await;
    let second = Bucket::start(true).await;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_path_buf();
    let settings = NormFsSettings {
        live_offload: true,
        system_queue: false,
        cloud_settings: Some(first.bearer()),
        queue_settings: QueueSettings::all_active().with_default_persist(Persist::CLOUD),
        mem_page_size: 4096,
        wal_settings: WalSettings {
            flush_retry_delay: Duration::from_millis(10),
            ..Default::default()
        },
        ..Default::default()
    };
    let queue;
    {
        let fs = Arc::new(NormFS::new(path.clone(), settings.clone()).await.unwrap());
        queue = fs.resolve("live-direct");
        fs.ensure_queue_exists_for_write(&queue).await.unwrap();
        first
            .objects
            .reject_store_put
            .store(true, Ordering::Release);
        assert_eq!(
            fs.enqueue(&queue, full_page_record("before"))
                .await
                .unwrap(),
            UintN::zero()
        );
        let flushing = {
            let fs = fs.clone();
            let queue = queue.clone();
            tokio::spawn(async move { fs.flush_queue(&queue).await })
        };
        tokio::time::timeout(
            Duration::from_secs(8),
            first.objects.store_put_rejected.notified(),
        )
        .await
        .unwrap();
        fs.prepare_offload(Some(&second.s3()))
            .await
            .unwrap()
            .apply();
        assert_eq!(
            fs.enqueue(&queue, full_page_record("after")).await.unwrap(),
            UintN::one()
        );
        first
            .objects
            .reject_store_put
            .store(false, Ordering::Release);
        flushing.await.unwrap().unwrap();
        fs.flush_queue(&queue).await.unwrap();
        let first_key = queue.to_cloud_key("", &UintN::one());
        let next_key = queue.to_cloud_key("", &UintN::from(2u64));
        first.wait_for_file(&first_key).await;
        second.wait_for_file(&next_key).await;
        assert!(!first.contains(&next_key) && !second.contains(&first_key));
        assert!(!queue.to_store_dir(&path).exists());
        fs.close().await.unwrap();
    }

    let fs = NormFS::new(
        path,
        NormFsSettings {
            cloud_settings: Some(first.bearer()),
            ..settings
        },
    )
    .await
    .unwrap();
    fs.ensure_queue_exists_for_write(&queue).await.unwrap();
    assert_eq!(
        fs.enqueue(&queue, full_page_record("after reopen"))
            .await
            .unwrap(),
        UintN::from(2u64)
    );
    fs.flush_queue(&queue).await.unwrap();
    first
        .wait_for_file(&queue.to_cloud_key("", &UintN::from(3u64)))
        .await;
    fs.close().await.unwrap();
}

#[tokio::test]
async fn direct_queue_can_use_memory_between_destinations_with_one_entry_sequence() {
    let first = Bucket::start(true).await;
    let second = Bucket::start(true).await;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_path_buf();
    let settings = NormFsSettings {
        live_offload: true,
        system_queue: false,
        queue_settings: QueueSettings::all_active().with_default_persist(Persist::CLOUD),
        mem_page_size: 4096,
        max_memory_usage: 16 * 1024,
        wal_settings: WalSettings {
            flush_retry_delay: Duration::from_millis(10),
            ..Default::default()
        },
        ..Default::default()
    };
    let fs = Arc::new(NormFS::new(path.clone(), settings).await.unwrap());
    let queue = fs.resolve("live-direct");
    fs.ensure_queue_exists_for_write(&queue).await.unwrap();

    tokio::time::timeout(Duration::from_secs(8), async {
        for id in 0..16u64 {
            assert_eq!(
                fs.enqueue(&queue, full_page_record("memory"))
                    .await
                    .unwrap(),
                UintN::from(id)
            );
        }
        fs.flush_queue(&queue).await.unwrap();
    })
    .await
    .unwrap();
    assert!(!fs.is_durable_through(&queue, 15));

    fs.prepare_offload(Some(&first.bearer()))
        .await
        .unwrap()
        .apply();
    first
        .objects
        .reject_store_put
        .store(true, Ordering::Release);
    assert_eq!(
        fs.enqueue(&queue, full_page_record("pending"))
            .await
            .unwrap(),
        UintN::from(16u64)
    );
    let flushing = {
        let fs = fs.clone();
        let queue = queue.clone();
        tokio::spawn(async move { fs.flush_queue(&queue).await })
    };
    tokio::time::timeout(
        Duration::from_secs(8),
        first.objects.store_put_rejected.notified(),
    )
    .await
    .unwrap();
    fs.prepare_offload(None).await.unwrap().apply();
    assert_eq!(
        fs.enqueue(&queue, full_page_record("disabled"))
            .await
            .unwrap(),
        UintN::from(17u64)
    );
    first
        .objects
        .reject_store_put
        .store(false, Ordering::Release);
    flushing.await.unwrap().unwrap();
    fs.flush_queue(&queue).await.unwrap();
    assert!(fs.is_durable_through(&queue, 16));
    assert!(!fs.is_durable_through(&queue, 17));

    fs.prepare_offload(Some(&second.s3()))
        .await
        .unwrap()
        .apply();
    assert_eq!(
        fs.enqueue(&queue, full_page_record("reenabled"))
            .await
            .unwrap(),
        UintN::from(18u64)
    );
    fs.flush_queue(&queue).await.unwrap();
    let first_key = queue.to_cloud_key("", &UintN::one());
    let next_key = queue.to_cloud_key("", &UintN::from(2u64));
    first.wait_for_file(&first_key).await;
    second.wait_for_file(&next_key).await;
    assert!(!first.contains(&next_key) && !second.contains(&first_key));
    assert!(fs.is_durable_through(&queue, 18));
    assert!(!queue.to_store_dir(&path).exists());
    fs.close().await.unwrap();
}

#[tokio::test]
async fn open_queues_follow_live_exclusions_in_rule_order() {
    let bucket = Bucket::start(true).await;
    for persist in [Persist::STORE, Persist::CLOUD] {
        let root = tempfile::tempdir().unwrap();
        let settings = NormFsSettings {
            live_offload: true,
            system_queue: false,
            cloud_settings: Some(bucket.bearer()),
            cloud_exclude: vec!["!*/video/tx".into(), "*/video/*".into()],
            queue_settings: QueueSettings::all_active().with_default_persist(Persist {
                cloud: true,
                ..persist
            }),
            ..Default::default()
        };
        let fs = NormFS::new(root.path().to_path_buf(), settings)
            .await
            .unwrap();
        let camera = fs.resolve("video/camera");
        let control = fs.resolve("video/tx");
        for queue in [&camera, &control] {
            fs.ensure_queue_exists_for_write(queue).await.unwrap();
            fs.enqueue(queue, full_page_record("before")).await.unwrap();
            fs.flush_queue(queue).await.unwrap();
        }
        let first = UintN::one();
        bucket
            .wait_for_file(&control.to_cloud_key("", &first))
            .await;
        assert!(!bucket.contains(&camera.to_cloud_key("", &first)));
        assert_eq!(
            camera.to_store_path(root.path(), &first).exists(),
            persist.store
        );

        fs.prepare_offload_excluding(Some(&bucket.bearer()), &["*/video/tx".into()])
            .await
            .unwrap()
            .apply();
        assert_eq!(
            fs.enqueue(&camera, full_page_record("after"))
                .await
                .unwrap(),
            UintN::one()
        );
        fs.flush_queue(&camera).await.unwrap();
        bucket.wait_for_file(&camera.to_cloud_key("", &first)).await;
        fs.enqueue(&control, full_page_record("now excluded"))
            .await
            .unwrap();
        fs.flush_queue(&control).await.unwrap();
        assert!(!bucket.contains(&control.to_cloud_key("", &UintN::from(2u64))));
        fs.close().await.unwrap();
    }
}

#[tokio::test]
async fn restart_keeps_pending_files_after_offload_has_been_enabled() {
    let bucket = Bucket::start(true).await;
    for activate in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().to_path_buf();
        let mut settings = NormFsSettings {
            live_offload: true,
            system_queue: false,
            queue_settings: QueueSettings::all_active().with_default_persist(Persist {
                cloud: true,
                ..Persist::STORE
            }),
            wal_settings: WalSettings {
                max_file_size: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        let queue;
        {
            let fs = NormFS::new(path.clone(), settings.clone()).await.unwrap();
            queue = fs.resolve("recordings");
            let excluded = if activate { "*/other" } else { "*/recordings" };
            fs.prepare_offload_excluding(Some(&bucket.bearer()), &[excluded.into()])
                .await
                .unwrap()
                .apply();
            fs.prepare_offload(None).await.unwrap().apply();
            fs.ensure_queue_exists_for_write(&queue).await.unwrap();
            fs.enqueue(&queue, full_page_record("local")).await.unwrap();
            fs.flush_queue(&queue).await.unwrap();
            fs.enqueue(&queue, full_page_record("latest"))
                .await
                .unwrap();
            fs.flush_queue(&queue).await.unwrap();
            fs.close().await.unwrap();
        }
        let unverified = queue.to_store_path(&path, &UintN::one());
        assert!(unverified.is_file());
        assert!(!bucket.contains(&queue.to_cloud_key("", &UintN::one())));
        settings.max_disk_usage_per_queue = Some(1024);
        let fs = NormFS::new(path, settings).await.unwrap();
        fs.ensure_queue_exists_for_write(&queue).await.unwrap();
        assert_eq!(unverified.is_file(), activate);
        assert_eq!(
            fs.enqueue(&queue, full_page_record("new")).await.unwrap(),
            UintN::from(2u64)
        );
        fs.close().await.unwrap();
    }
}

async fn check_live_offload(mut persist: Persist) {
    persist.cloud = true;
    let root = tempfile::tempdir().unwrap();
    let local = NormFS::new(
        root.path().to_path_buf(),
        NormFsSettings {
            live_offload: true,
            system_queue: false,
            mem_page_size: 4096,
            queue_settings: QueueSettings::all_active().with_default_persist(persist),
            wal_settings: WalSettings {
                write_interval: Duration::from_millis(10),
                max_file_size: 1,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let queue = local.resolve("recordings");
    local.ensure_queue_exists_for_write(&queue).await.unwrap();
    let expected = [
        "before",
        "after invalid config",
        "after switch",
        "while disabled",
    ];
    let write = |data: &'static str| {
        let fs = &local;
        let queue = &queue;
        async move {
            let entry = fs.enqueue(queue, full_page_record(data)).await.unwrap();
            fs.flush_queue(queue).await.unwrap();
            if persist.wal {
                fs.enqueue(queue, full_page_record("rotate")).await.unwrap();
            }
            entry
        }
    };
    let key = |n: u64| {
        let file = if persist.wal { 2 * n - 1 } else { n };
        queue.to_cloud_key("", &UintN::from(file))
    };
    let before = write(expected[0]).await;
    let first = Bucket::start(true).await;
    let prepared = local.prepare_offload(Some(&first.bearer())).await.unwrap();
    assert!(!local.offload_active());
    assert!(!first.contains(&key(1)));
    prepared.apply();
    first.wait_for_file(&key(1)).await;

    let rejected = Bucket::start(false).await;
    assert!(local
        .prepare_offload(Some(&rejected.bearer()))
        .await
        .is_err());
    let unchanged = write(expected[1]).await;
    first.wait_for_file(&key(2)).await;

    let second = Bucket::start(true).await;
    local
        .prepare_offload(Some(&second.s3()))
        .await
        .unwrap()
        .apply();
    let switched = write(expected[2]).await;
    second.wait_for_file(&key(3)).await;
    assert!(!second.contains(&key(1)));
    assert!(!first.contains(&key(3)));
    local.prepare_offload(None).await.unwrap().apply();
    assert!(!local.offload_active());
    let disabled = write(expected[3]).await;
    assert!(!second.contains(&key(4)));

    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let step = if persist.wal { 2 } else { 1 };
    local
        .read(&queue, ReadPosition::Absolute(before.clone()), 4, step, tx)
        .await
        .unwrap();
    for (entry, value) in [before, unchanged, switched, disabled]
        .into_iter()
        .zip(expected)
    {
        let found = rx.recv().await.unwrap();
        assert_eq!(found.id, entry);
        assert_eq!(found.data, full_page_record(value));
    }
}

fn full_page_record(label: &str) -> Bytes {
    let mut record = label.as_bytes().to_vec();
    record.resize(4000, 0xA5);
    Bytes::from(record)
}

#[tokio::test]
async fn enabling_retention_live_keeps_pending_uploads_and_the_latest_file() {
    let bucket = Bucket::start(true).await;
    let root = tempfile::tempdir().unwrap();
    let settings = NormFsSettings {
        live_offload: true,
        system_queue: false,
        queue_settings: QueueSettings::all_active().with_default_persist(Persist {
            cloud: true,
            ..Persist::STORE
        }),
        wal_settings: WalSettings {
            max_file_size: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let fs = NormFS::new(root.path().to_path_buf(), settings)
        .await
        .unwrap();
    let pending = fs.resolve("pending");
    let excluded = fs.resolve("excluded");
    fs.prepare_offload_excluding(Some(&bucket.bearer()), &["*/excluded".into()])
        .await
        .unwrap()
        .apply();
    fs.prepare_offload(None).await.unwrap().apply();

    for queue in [&pending, &excluded] {
        fs.ensure_queue_exists_for_write(queue).await.unwrap();
        for label in ["old", "latest"] {
            fs.enqueue(queue, full_page_record(label)).await.unwrap();
            fs.flush_queue(queue).await.unwrap();
        }
    }

    assert_eq!(fs.max_disk_usage_per_queue().await, None);
    assert!(fs.set_max_disk_usage_per_queue(Some(2)).await.is_err());
    assert_eq!(fs.max_disk_usage_per_queue().await, None);
    fs.set_max_disk_usage_per_queue(Some(1024)).await.unwrap();
    assert_eq!(fs.max_disk_usage_per_queue().await, Some(1024));
    let first = UintN::one();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while excluded.to_store_path(root.path(), &first).exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    fs.set_max_disk_usage_per_queue(None).await.unwrap();
    assert!(pending.to_store_path(root.path(), &first).is_file());
    assert!(excluded
        .to_store_path(root.path(), &first.increment())
        .is_file());
    fs.close().await.unwrap();
}
