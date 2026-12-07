use bytes::Bytes;
use normfs_store::{Backend, BackendError, Body};
use normfs_types::QueueIdResolver;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::errors::CloudError;
use crate::{BearerSettings, CloudClient, CloudSettings, S3Settings};

struct Request {
    head: String,
    body: Vec<u8>,
}

async fn server(replies: Vec<String>) -> (url::Url, JoinHandle<Vec<Request>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/s/storage/v1/", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let task = tokio::spawn(async move {
        let mut requests = Vec::new();
        for reply in replies {
            let (mut socket, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let mut data = Vec::new();
            let mut buffer = vec![0; 8192];
            loop {
                let size = socket.read(&mut buffer).await.unwrap();
                assert!(size > 0);
                data.extend_from_slice(&buffer[..size]);
                let Some(end) = data.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let head = String::from_utf8(data[..end].to_vec()).unwrap();
                let length: usize = head
                    .lines()
                    .find_map(|line| {
                        line.to_lowercase()
                            .strip_prefix("content-length:")
                            .map(str::trim)
                            .map(str::to_owned)
                    })
                    .map(|n| n.parse().unwrap())
                    .unwrap_or(0);
                if data.len() < end + 4 + length {
                    continue;
                }
                requests.push(Request {
                    head,
                    body: data[end + 4..].to_vec(),
                });
                socket.write_all(reply.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
                break;
            }
        }
        requests
    });
    (url, task)
}

fn response(status: u16, body: &str) -> String {
    format!(
        "HTTP/1.1 {status} Test\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

#[tokio::test]
async fn destination_check_requires_conditional_writes_and_access_to_the_result() {
    let listing = "<ListBucketResult><Contents><Key>prefix/inst/.normfs-upload-check</Key><Size>0</Size></Contents></ListBucketResult>";
    let (url, requests) = server(vec![
        response(200, ""),
        response(412, ""),
        response(200, ""),
        response(200, ""),
        response(200, listing),
    ])
    .await;
    let client = CloudClient::new_bearer(url, "test-only-token").unwrap();
    let store = crate::CloudStore::new(Arc::new(client), "prefix");
    store.check_destination("inst").await.unwrap();
    let requests = requests.await.unwrap();
    for request in &requests[..2] {
        assert!(
            request
                .head
                .starts_with("PUT /s/storage/v1/prefix/inst/.normfs-upload-check ")
        );
        assert!(request.head.to_lowercase().contains("if-none-match: *\r\n"));
        assert!(request.body.is_empty());
    }

    let (url, requests) = server(vec![response(200, ""), response(200, "")]).await;
    let client = CloudClient::new_bearer(url, "test-only-token").unwrap();
    let store = crate::CloudStore::new(Arc::new(client), "prefix");
    assert!(store.check_destination("inst").await.is_err());
    assert_eq!(requests.await.unwrap().len(), 2);
}

#[tokio::test]
async fn conditional_file_retry_only_accepts_identical_remote_bytes() {
    let (url, requests) = server(vec![
        response(412, ""),
        response(200, "data"),
        response(412, ""),
        response(200, "else"),
    ])
    .await;
    let client = CloudClient::new_bearer(url, "test-only-token").unwrap();
    let store = crate::CloudStore::new(Arc::new(client), "").with_create_only();
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let id = uintn::UintN::one();
    let body = || Body::Runs(vec![Bytes::from_static(b"data")]);
    store.put(&queue, &id, body()).await.unwrap();
    assert!(matches!(
        store.put(&queue, &id, body()).await,
        Err(BackendError::Status(412))
    ));
    let requests = requests.await.unwrap();
    for index in [0, 2] {
        assert!(
            requests[index]
                .head
                .to_lowercase()
                .contains("if-none-match: *\r\n")
        );
    }
}

#[tokio::test]
async fn a_streamed_s3_create_signs_the_precondition() {
    let (url, requests) = server(vec![response(412, "")]).await;
    let client = CloudClient::new(
        url,
        "bucket".into(),
        "region".into(),
        "key".into(),
        "secret".into(),
    )
    .unwrap();
    let cursor = std::io::Cursor::new(b"abc");
    assert_eq!(
        client.put_reader("key", cursor, 3, true).await.unwrap(),
        412
    );
    let requests = requests.await.unwrap();
    let head = &requests[0].head;
    assert!(head.to_lowercase().contains("if-none-match: *\r\n"));
    let path = head.split_ascii_whitespace().nth(1).unwrap();
    let url = url::Url::parse(&format!("http://gateway{path}")).unwrap();
    assert!(
        url.query_pairs()
            .any(|(key, value)| key == "X-Amz-SignedHeaders"
                && value.split(';').any(|header| header == "if-none-match"))
    );
    assert_eq!(requests[0].body, b"abc");
}

#[tokio::test]
async fn bearer_upload_range_listing_and_auth_failure_keep_one_credential_source() {
    let page1 = "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>next+page</NextContinuationToken><Contents><Key>prefix/one</Key><Size>4</Size></Contents></ListBucketResult>";
    let page2 = "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>prefix/two</Key><Size>5</Size></Contents></ListBucketResult>";
    let (mut url, requests) = server(vec![
        response(200, ""),
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 100000\r\n\r\n".into(),
        response(206, "part"),
        response(200, page1),
        response(200, page2),
        response(404, ""),
        response(403, ""),
    ])
    .await;
    url.path_segments_mut().unwrap().pop_if_empty();
    assert_eq!(url.path(), "/s/storage/v1");
    let client = CloudClient::new_bearer(url, "test-only-token")
        .unwrap()
        .with_upload_limit(1)
        .with_list_page_size(1);
    let key = "prefix/space +?/file.store";
    let body = vec![7u8; 100000];
    assert_eq!(
        client
            .put_object_stream(key, std::io::Cursor::new(body.clone()), body.len() as u64)
            .await
            .unwrap(),
        200
    );
    assert_eq!(client.head_object(key).await.unwrap(), Some(100000));
    assert_eq!(
        client.get_object_range(key, 5, Some(8)).await.unwrap(),
        Some(Bytes::from_static(b"part"))
    );
    let listing = client.list_objects("prefix/", Some("/")).await.unwrap();
    assert_eq!(listing.contents.len(), 2);
    assert_eq!(listing.contents[1].key, "prefix/two");
    assert_eq!(client.get_object("missing").await.unwrap(), None);
    assert!(matches!(
        client.head_object("forbidden").await,
        Err(CloudError::InvalidStatusCode(403))
    ));
    let requests = requests.await.unwrap();
    assert_eq!(requests[0].body, body);
    for request in &requests {
        assert_eq!(
            request
                .head
                .lines()
                .filter(|l| l.eq_ignore_ascii_case("authorization: Bearer test-only-token"))
                .count(),
            1
        );
        assert!(!request.head.to_lowercase().contains("x-amz"));
        assert!(
            !request
                .head
                .lines()
                .next()
                .unwrap()
                .contains("test-only-token")
        );
    }
    let target = requests[0]
        .head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap();
    assert_eq!(
        urlencoding::decode(target).unwrap(),
        format!("/s/storage/v1/{key}")
    );
    assert!(requests[2].head.to_lowercase().contains("range: bytes=5-8"));
    let target = requests[4]
        .head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap();
    let url = url::Url::parse(&format!("http://localhost{target}")).unwrap();
    assert_eq!(url.path(), "/s/storage/v1/");
    let query: std::collections::HashMap<_, _> = url.query_pairs().collect();
    assert_eq!(query.get("continuation-token").unwrap(), "next+page");
    assert_eq!(query.get("prefix").unwrap(), "prefix/");
    assert_eq!(query.get("list-type").unwrap(), "2");
    assert_eq!(query.get("max-keys").unwrap(), "1");
    assert!(client.bucket().is_none() && client.credentials().is_none());
}

#[tokio::test]
async fn bearer_redirects_and_path_normalization_are_refused() {
    let (url,requests)=server(vec!["HTTP/1.1 307 Redirect\r\nLocation: /another-service\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".into()]).await;
    let client = CloudClient::new_bearer(url, "secret-value").unwrap();
    for key in [
        "",
        "/absolute",
        "one//two",
        "one/../two",
        "./one",
        "one\\two",
    ] {
        assert!(matches!(
            client.get_object(key).await,
            Err(CloudError::InvalidObjectKey)
        ));
    }
    assert!(matches!(
        client.create_bucket().await,
        Err(CloudError::ManagedBucket)
    ));
    assert!(matches!(
        client.get_object("safe").await,
        Err(CloudError::InvalidStatusCode(307))
    ));
    assert_eq!(requests.await.unwrap().len(), 1);
}

#[test]
fn invalid_bearer_config_and_debug_never_echo_secrets() {
    for (url, token) in [
        ("ftp://example.com/api/", "secret-value"),
        ("https://secret-value@example.com/api/", "secret-value"),
        (
            "https://example.com/api/?token=secret-value",
            "secret-value",
        ),
        ("https://example.com/api/#secret-value", "secret-value"),
        ("https://example.com/api/", ""),
        ("https://example.com/api/", "secret-value\r\nInjected: yes"),
    ] {
        let error = match CloudClient::new_bearer(url.parse().unwrap(), token) {
            Ok(_) => panic!("invalid config accepted"),
            Err(error) => error,
        };
        assert!(!error.to_string().contains("secret-value"));
    }
    let bearer: CloudSettings = BearerSettings {
        endpoint: "https://example.com/api/".into(),
        token: "secret-value".into(),
        prefix: "prefix".into(),
    }
    .into();
    let s3: CloudSettings = S3Settings {
        endpoint: "https://secret-value@example.com/".into(),
        bucket: "b".into(),
        region: "r".into(),
        access_key: "secret-value".into(),
        secret_key: "secret-value".into(),
        prefix: "p".into(),
    }
    .into();
    assert!(!format!("{bearer:?} {s3:?}").contains("secret-value"));
}

#[tokio::test]
async fn bearer_store_requires_matching_remote_size_before_accepting_upload() {
    use normfs_store::{Backend, BackendError, Body};
    use normfs_types::QueueIdResolver;
    use std::sync::Arc;
    use uintn::UintN;

    let (url, requests) = server(vec![
        response(200, ""),
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 3\r\n\r\n".into(),
        response(200, ""),
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 4\r\n\r\n".into(),
        response(200, "data"),
    ])
    .await;
    let client = CloudClient::new_bearer(url, "test-only-token").unwrap();
    let store = crate::S3Store::new(Arc::new(client), "prefix");
    let queue = QueueIdResolver::new("instance").resolve("camera");
    let id = UintN::from(1u64);
    let first = store
        .put(&queue, &id, Body::Runs(vec![Bytes::from_static(b"data")]))
        .await;
    assert!(matches!(
        first,
        Err(BackendError::SizeMismatch {
            local: 4,
            remote: 3
        })
    ));
    store
        .put(&queue, &id, Body::Runs(vec![Bytes::from_static(b"data")]))
        .await
        .unwrap();
    assert_eq!(
        store.get(&queue, &id).await.unwrap(),
        Some(Bytes::from_static(b"data"))
    );
    let requests = requests.await.unwrap();
    assert_eq!(
        requests[0].head.lines().next(),
        requests[2].head.lines().next()
    );
    assert_eq!(requests[0].body, requests[2].body);
}
