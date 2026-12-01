use crate::{zstd_compress_at, zstd_decompress};

#[test]
fn wire_compression_uses_the_requested_level_when_supported() {
    let data: Vec<u8> = (0..4096)
        .flat_map(|i| format!("queue {} entry {}\n", i % 13, i).into_bytes())
        .collect();
    for level in [1, 3, 10, 1] {
        let frame = zstd_compress_at(&data, level).unwrap();
        #[cfg(not(feature = "pure-rust"))]
        let expected = zstd::bulk::compress(&data, level).unwrap();
        #[cfg(feature = "pure-rust")]
        let expected = ruzstd::encoding::compress_to_vec(
            &data[..],
            ruzstd::encoding::CompressionLevel::Fastest,
        );
        assert_eq!(frame, expected, "level {level}");
        assert_eq!(zstd_decompress(&frame).unwrap(), data);
    }
}
