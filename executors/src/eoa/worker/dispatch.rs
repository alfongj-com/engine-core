//! Bound both the number of outstanding grants and the number of transactions
//! each grant can start together. This pure function is also checked by Kani.

const MAX_GROUP: usize = 32;

pub(super) fn layout(concurrency: usize) -> Option<(usize, usize)> {
    if !(1..=128).contains(&concurrency) {
        return None;
    }
    let groups = concurrency.div_ceil(MAX_GROUP);
    Some((groups, concurrency / groups))
}
