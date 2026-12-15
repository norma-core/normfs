use super::raised_nofile_limit;
use libc::{rlim_t, rlimit, RLIM_INFINITY};

fn limits(soft: rlim_t, hard: rlim_t) -> rlimit {
    rlimit {
        rlim_cur: soft,
        rlim_max: hard,
    }
}

#[test]
fn raises_only_the_soft_limit_up_to_the_hosts_ceiling() {
    for (hard, expected) in [(4096, 4096), (524_288, 256_000), (RLIM_INFINITY, 256_000)] {
        let next = raised_nofile_limit(limits(1024, hard)).unwrap();
        assert_eq!(next.rlim_cur, expected);
        assert_eq!(next.rlim_max, hard);
    }
}

#[test]
fn leaves_capped_or_already_sufficient_limits_untouched() {
    for (soft, hard) in [
        (4096, 4096),
        (256_000, 524_288),
        (524_288, RLIM_INFINITY),
        (RLIM_INFINITY, RLIM_INFINITY),
    ] {
        assert!(raised_nofile_limit(limits(soft, hard)).is_none());
    }
}
