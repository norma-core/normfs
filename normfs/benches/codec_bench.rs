//! Cost of encoding and decoding the wire messages, one case at a time.
//!
//!   cargo bench -p normfs --bench codec_bench
//!   cargo bench -p normfs --bench codec_bench -- response_encode_entry_80
//!
//! Each case runs for a fixed [`RUN`], long enough that a frequency step or a
//! neighbour's burst is averaged over rather than landing in one sample. The
//! messages are the ones the server handles most: a batched write, a read
//! request, and a read entry on its way back. A decode case also takes every
//! packet, id and payload out of the message, as its caller would.

use bytes::Bytes;
use normfs::proto::system as pb;
use normfs::proto::{
    read_response, write_response, ClientRequest, Encoding, Offset, Request, Response,
    ServerResponse,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const RUN: Duration = Duration::from_secs(30);

/// Counts what each case asks of the heap, which a timing alone does not show.
struct Counting;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static ALLOCATED: AtomicU64 = AtomicU64::new(0);

// SAFETY: every call is passed to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        ALLOCATED.fetch_add(layout.size() as u64, Ordering::Relaxed);
        // SAFETY: the caller's contract is the system allocator's.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: ptr came from System.alloc above with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static HEAP: Counting = Counting;

/// Iterations between looks at the clock, so reading it is not what is measured.
const BATCH: u64 = 1024;

fn id(n: u64) -> Bytes {
    Bytes::copy_from_slice(&n.to_le_bytes())
}

/// An ET_FILE_IN_CLOUD record as prost wrote it: no encoder for events is
/// public, the system queue being their only writer.
const EVENT: &str = concat!(
    "0a1108959aef3a108080c0a5cdd5b1b618182a100122122f696e73742f726f626f742f63616d657261526a0a",
    "0a0a083412000000000000120a0a08e803000000000000183220802028a846300338014240ababababababab",
    "abababababababababababababababababababababababababababababababababababababababababababab",
    "ababababababababababababab480150015a3a0a297072656669782f696e73742f726f626f742f63616d6572",
    "612f3030302f3031322f33342e73746f726510fa011a0a0a083412000000000000",
);

fn event() -> Bytes {
    EVENT
        .as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

fn run(only: Option<&str>, name: &str, bytes: usize, mut op: impl FnMut()) {
    if only.is_some_and(|only| only != name) {
        return;
    }
    let heap = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    let (allocations, allocated) = (heap(&ALLOCATIONS), heap(&ALLOCATED));
    let start = Instant::now();
    let mut iterations = 0u64;
    while start.elapsed() < RUN {
        for _ in 0..BATCH {
            op();
        }
        iterations += BATCH;
    }
    let elapsed = start.elapsed().as_secs_f64();
    let per_op = |total: u64| total as f64 / iterations as f64;
    println!(
        "{name:<28} {bytes:>5} B {:>9.1} ns/op {:>12.0} ops/s {:>6.2} allocs/op {:>8.1} heap B/op  ({iterations} in {elapsed:.1} s)",
        elapsed * 1e9 / iterations as f64,
        iterations as f64 / elapsed,
        per_op(heap(&ALLOCATIONS) - allocations),
        per_op(heap(&ALLOCATED) - allocated),
    );
}

fn main() {
    let only = std::env::args().nth(1).filter(|a| !a.starts_with('-'));
    let only = only.as_deref();

    let packets: Vec<Bytes> = (0..16u8).map(|i| Bytes::from(vec![i; 80])).collect();
    let request = Request::Write {
        write_id: 7,
        queue_id: "robot/camera",
        packets: &packets,
    };
    let buf = Bytes::from(request.encode().unwrap());
    run(only, "request_decode_write_16x80", buf.len(), || {
        let request = ClientRequest::decode(black_box(buf.clone())).unwrap();
        for packet in request.write.as_ref().unwrap().packets() {
            black_box(packet);
        }
    });
    run(only, "request_encode_write_16x80", buf.len(), || {
        black_box(black_box(&request).encode().unwrap());
    });

    let offset = id(1 << 40);
    let request = Request::Read {
        read_id: 9,
        queue_id: "robot/camera",
        offset: Some(Offset {
            id: Some(&offset),
            r#type: 1,
        }),
        limit: 1000,
        step: 1,
        accept_encodings: &[0, 1],
    };
    let buf = Bytes::from(request.encode().unwrap());
    run(only, "request_decode_read", buf.len(), || {
        let request = ClientRequest::decode(black_box(buf.clone())).unwrap();
        let read = request.read.as_ref().unwrap();
        black_box((read.queue_id(), read.offset(), read.accept_encodings()));
    });

    for size in [80, 4096] {
        let data = vec![0xab; size];
        let response = Response::Read {
            read_id: 9,
            result: read_response::Result::RrEntry,
            id: Some(&offset),
            data: &data,
            data_source: read_response::DataSource::DsMemory,
            encoding: Encoding::EncNone,
        };
        let buf = Bytes::from(response.encode().unwrap());
        run(
            only,
            &format!("response_encode_entry_{size}"),
            buf.len(),
            || {
                black_box(black_box(&response).encode().unwrap());
            },
        );
        run(
            only,
            &format!("response_decode_entry_{size}"),
            buf.len(),
            || {
                let response = ServerResponse::decode(black_box(buf.clone())).unwrap();
                let read = response.read().unwrap();
                black_box((read.id(), read.data()));
            },
        );
    }

    let ids: Vec<Bytes> = (0..16).map(id).collect();
    let response = Response::Write {
        write_id: 7,
        result: write_response::Result::WrDone,
        ids: &ids,
    };
    let buf = response.encode().unwrap();
    run(only, "response_encode_write_16", buf.len(), || {
        black_box(black_box(&response).encode().unwrap());
    });

    let buf = event();
    run(only, "event_decode_file_in_cloud", buf.len(), || {
        let event = pb::Event::decode(black_box(buf.clone())).unwrap();
        let file = event.file().unwrap();
        let in_cloud = event.in_cloud().unwrap();
        black_box((
            event.queue(),
            file.file_id(),
            file.first_id(),
            file.content_signature(),
            in_cloud.key(),
            in_cloud.in_cloud_through(),
        ));
    });
}
