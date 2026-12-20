//! Pure direct-delivery decisions. Also compiled by the independent Kani crate.

pub(super) const LOOKAHEAD: usize = 8;

/// A frozen provider cannot renew an old view. Reject a rollback without
/// replacing the high water mark. A lagging provider can catch up later.
pub(super) fn observation<T: Copy>(
    previous: Option<(u64, T)>,
    slot: u64,
    now: T,
) -> Option<(u64, T)> {
    match previous {
        Some((last, _)) if slot < last => None,
        Some((last, _)) if slot == last => previous,
        _ => Some((slot, now)),
    }
}

/// Count distinct producers, not slots. A producer often owns consecutive slots.
/// Never use the entire contact list as a substitute for a missing schedule.
pub(super) fn leaders<T: Copy + Eq>(schedule: &[T]) -> [Option<T>; 2] {
    let Some(&first) = schedule.first() else {
        return [None, None];
    };
    let next = schedule.iter().take(LOOKAHEAD).find(|&&key| key != first);
    [Some(first), next.copied()]
}

/// The RPC supplies untrusted socket addresses. Use only IPv4 unicast on
/// unprivileged ports. The isolated validator profile cannot dial the LAN.
/// DNS, IPv6 (including IPv4-mapped addresses) and guessed ports are excluded.
pub(super) fn endpoint_allowed(local: bool, addr: [u8; 4], port: u16) -> bool {
    if port < 1024 {
        return false;
    }
    if local {
        return addr == [127, 0, 0, 1];
    }
    !matches!(
        addr,
        [0 | 10 | 127 | 224..=255, ..]
            | [100, 64..=127, ..]
            | [169, 254, ..]
            | [172, 16..=31, ..]
            | [192, 0, 0 | 2, _]
            | [192, 88, 99, _]
            | [192, 168, ..]
            | [198, 18 | 19, ..]
            | [198, 51, 100, _]
            | [203, 0, 113, _]
            | [168, 63, 129, 16] // platform service address on Azure
    )
}

/// A pending RPC is distinct from an explicit rejection or wrong signature.
/// The second preflight can only stand in while the original is unanswered.
pub(super) fn permitted(
    rpc_ack: Option<bool>,
    signed_simulation: bool,
    still_owner: bool,
    fresh_route: bool,
) -> bool {
    still_owner && fresh_route && rpc_ack.unwrap_or(signed_simulation)
}
