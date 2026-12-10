/// FNV-1a, to pin an encoding too long to write out.
pub(crate) fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// `golden` is the length and FNV-1a of what prost wrote for the same message
/// before it was dropped.
pub(crate) fn assert_golden(what: &str, bytes: &[u8], golden: (usize, u64)) {
    assert_eq!((bytes.len(), fnv(bytes)), golden, "{what}");
}
