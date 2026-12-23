//! keys <folder> <queue> <file number>          instance id, nonce, ciphertext of "abc"
//! check <folder> <queue> <file number> <store file> <out>    both signatures, decrypts, unpacks, writes the WAL bytes to <out>
use bytes::Bytes;
use normfs_crypto::CryptoContext;
use normfs_store::{AnyFileAuthentication, parser, store_header_v1::AnyStoreHeader, zstd_decompress};
use normfs_types::QueueIdResolver;
use uintn::UintN;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let ctx = CryptoContext::open(&a[2]).unwrap();
    let queue = QueueIdResolver::new(ctx.instance_id_hex()).resolve(&a[3]);
    let file = UintN::from(a[4].parse::<u64>().unwrap());
    let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
    if a[1] == "keys" {
        let (nonce, c) = ctx.encrypt(&queue, &file, &Bytes::from_static(b"abc")).unwrap();
        println!("{}\n{}\n{}\n{}", ctx.instance_id_hex(), queue.as_str(), hex(&nonce), hex(&c));
        return;
    }
    let data = std::fs::read(&a[5]).unwrap();
    let head = parser::extract_wal_header(&data, &ctx, &queue, &file, true).expect("signatures, decryption or header");
    let (_, n) = AnyFileAuthentication::from_bytes(&data).unwrap();
    let (h, m) = AnyStoreHeader::from_bytes(&data[n..]).unwrap();
    let mut body = Bytes::copy_from_slice(&data[n + m..]);
    if h.is_encrypted() { body = ctx.decrypt(&queue, &file, &body.slice(..12), &body.slice(12..)).unwrap(); }
    if h.is_compressed() { body = zstd_decompress(&body).unwrap().into(); }
    std::fs::write(&a[6], &body).unwrap();
    assert_eq!(head.num_entries_before, h.num_entries_before());
    println!("{} {} {:?} {:?}", h.num_entries_before(), h.num_entries(), h.compression(), h.encryption());
}
