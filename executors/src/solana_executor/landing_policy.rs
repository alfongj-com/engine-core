//! Pure v0 budget and delayed feedback rules. Included verbatim in formal/rust.
//! Prices are micro-lamports per CU. Spending caps are whole priority lamports.
pub(super) const MAX_UNITS: u32 = 1_400_000;
const MICRO: u128 = 1_000_000;
const MIN_DATA: u32 = 1 << 20;
pub(super) const MAX_DATA: u32 = 64 << 20;

/// Bound both variable terms of the scheduler cost estimate. For account
/// data allow twice the simulated size with a 1 MiB minimum. Older RPCs
/// may omit this measurement, in which case keep the full network limit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Budget {
    pub units: u32,
    pub data: Option<u32>,
}

impl Budget {
    pub fn probe(requested: Option<u32>) -> Self {
        Self {
            units: requested.unwrap_or(MAX_UNITS),
            data: requested.is_none().then_some(MAX_DATA),
        }
    }

    pub fn simulated(consumed: u64, loaded: Option<u32>) -> Option<Self> {
        let bytes = match loaded {
            Some(n) if n > MAX_DATA => return None,
            Some(n @ 1..=MAX_DATA) => (n * 2).clamp(MIN_DATA, MAX_DATA),
            _ => MAX_DATA,
        };
        Some(Self {
            units: simulation_limit(consumed)?,
            data: Some(bytes),
        })
    }

    pub fn valid_data(self, requested: Option<u32>) -> bool {
        match (requested, self.data) {
            (Some(_), None) => true,
            (None, Some(bytes)) => (MIN_DATA..=MAX_DATA).contains(&bytes),
            _ => false,
        }
    }
}

pub(super) fn valid_limit(units: u32) -> bool {
    (1..=MAX_UNITS).contains(&units)
}

pub(super) fn simulation_limit(consumed: u64) -> Option<u32> {
    let units = u32::try_from(consumed).ok().filter(|&n| valid_limit(n))?;
    Some((units + units.div_ceil(10)).min(MAX_UNITS))
}

/// Check the actual wire fields independently of the price suggestion. Comparing
/// before division implements ceil(units * price / MICRO) <= cap exactly.
pub(super) fn permitted(units: u32, price: u64, cap: u64, requested: Option<u32>) -> bool {
    valid_limit(units)
        && requested.is_none_or(|limit| limit == units)
        && u128::from(units) * u128::from(price) <= u128::from(cap) * MICRO
}

// The wire guard treats even an incorrect quotient as untrusted.
pub(super) fn unit_ceiling(budget: u128, units: u32) -> u128 {
    budget / u128::from(units)
}

pub(super) fn quote(units: u32, wanted: u64, cap: u64) -> Option<u64> {
    if !valid_limit(units) {
        return None;
    }
    let ceiling = unit_ceiling(u128::from(cap) * MICRO, units);
    let price = u128::from(wanted).min(ceiling) as u64;
    permitted(units, price, cap, None).then_some(price)
}

pub(super) fn fresh(slot: u64, observed: u64) -> bool {
    slot.checked_sub(observed).is_some_and(|age| age < 20)
}

/// Zero-based nearest rank, one observation per slot. The caller sorts prices.
pub(super) fn index(count: usize, target: u8, feedback: Feedback) -> Option<usize> {
    if !(1..=20).contains(&count) {
        return None;
    }
    let base: i16 = match target {
        1 => 95,
        2 => 90,
        3..=4 => 75,
        _ => 50,
    };
    // Adjust the rank rather than multiplying prices. The writable-account
    // history can include our own earlier bids. Compounding those can run
    // straight to the cap, or underbid a stable congested market.
    let percentile = (base + 3 * i16::from(feedback.level)).clamp(1, 100) as usize;
    Some((count * percentile).div_ceil(100) - 1)
}

// Adapt at most once per observed submission slot, irrespective of worker
// concurrency. Late observations for older slots cannot roll back newer ones.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct Feedback {
    pub slot: Option<u64>,
    pub previous: i8,
    pub level: i8,
}

impl Feedback {
    pub fn observe(&mut self, sent: u64, included: u64, target: u8) {
        let Some(delay) = included.checked_sub(sent) else {
            return;
        };
        if self.slot.is_some_and(|slot| sent < slot) {
            return;
        }
        // One missed deadline outweighs several early inclusions. For a burst
        // with mixed results the worst result wins, independent of arrival order.
        let step = match delay.cmp(&u64::from(target)) {
            std::cmp::Ordering::Less => -1,
            std::cmp::Ordering::Equal => 0,
            std::cmp::Ordering::Greater => 3,
        };
        if self.slot != Some(sent) {
            self.slot = Some(sent);
            self.previous = self.level;
            self.level = -8;
        }
        self.level = self.level.max((self.previous + step).clamp(-8, 8));
    }
}

/// A recent absence at the requested slot can signal that the minimum
/// observed price is clearing only a fraction of demand. It is never a
/// conclusion about execution. Use it briefly for *future* positive bids.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Pressure {
    pub sent: u64,
    pub seen: u64,
    pub price: u64,
}

impl Pressure {
    pub fn update(
        previous: Option<Self>,
        sent: u64,
        seen: u64,
        target: u8,
        price: u64,
    ) -> Option<Self> {
        let deadline = u64::from(target);
        if price == 0
            || !seen
                .checked_sub(sent)
                .is_some_and(|age| (deadline..=deadline + 4).contains(&age))
        {
            return previous;
        }
        if previous
            .is_some_and(|last| sent < last.sent || (sent == last.sent && price <= last.price))
        {
            return previous;
        }
        Some(Self { sent, seen, price })
    }

    pub fn active(self, now: u64, target: u8, floor: u64) -> bool {
        floor > 0
            && self.seen <= now
            && now.saturating_sub(self.sent) <= u64::from(target) + 10
            && self.price.saturating_mul(2) > floor
    }

    // Prefer evidence of a new clearing price to repeated doubling. Limit
    // the step even when both peers paid an extreme premium.
    pub fn suggest(self, floor: u64, peer: u64) -> u64 {
        let next = if peer > self.price {
            peer.min(self.price.saturating_mul(4))
        } else {
            self.price.saturating_mul(2)
        };
        floor.max(next)
    }
}

/// Only this short-lived lookup trigger can be shared across a pool. An
/// absence on another shard cannot authorize speculative doubling.
#[derive(Clone, Copy, Default)]
pub(super) struct Stalls {
    pub paid: Option<Pressure>,
    pub zero: Option<u64>,
}

impl Stalls {
    pub fn observe(&mut self, sent: u64, seen: u64, target: u8, price: u64) {
        self.paid = Pressure::update(self.paid, sent, seen, target, price);
        self.zero = zero_miss(self.zero, sent, seen, target, price);
    }

    pub fn probe(self, now: u64, target: u8, floor: u64, latest_zero: Option<u64>) -> bool {
        self.paid.is_some_and(|p| p.active(now, target, floor))
            || check_zero_floor(now, self.zero, latest_zero, floor)
    }
}

/// With no local stall, use only a verified price. Bound any step on a
/// positive market relative to this payer's own price estimate.
pub(super) fn shared_bid(floor: u64, peer: u64) -> u64 {
    if floor == 0 {
        peer
    } else {
        floor.max(peer.min(floor.saturating_mul(4)))
    }
}

/// A payer's own recently authorized prices can feed back into its market.
/// Keep a high water mark for one history window. An RPC may report the
/// effective CU price after rounding the total charge up to whole lamports.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct RecentBid {
    pub slot: u64,
    pub price: u64,
}

impl RecentBid {
    pub fn record(previous: Option<Self>, slot: u64, price: u64, units: u32) -> Option<Self> {
        if !valid_limit(units) || price == 0 {
            return previous;
        }
        let upper = price.saturating_add(999_999 / u64::from(units));
        if previous
            .is_some_and(|last| slot < last.slot || (fresh(slot, last.slot) && upper < last.price))
        {
            return previous;
        }
        Some(Self { slot, price: upper })
    }

    pub fn may_include(self, now: u64, price: u64) -> bool {
        price > 0 && price <= self.price && fresh(now, self.slot)
    }
}

/// Keep the full quote unless there are at least four distinct fresh slots
/// supporting a lower price on all writable accounts except the payer.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct SharedWindow {
    pub count: u8,
    pub peak: u64,
}

impl SharedWindow {
    pub fn add(&mut self, now: u64, slot: u64, price: u64) {
        // History is sorted newest first by the caller. Do not let a
        // superseded price override four more recent observations.
        if self.count < 4 && now.checked_sub(slot).is_some_and(|age| age < 8) {
            self.count += 1;
            self.peak = self.peak.max(price);
        }
    }

    pub fn select(self, full: u64) -> u64 {
        if self.count >= 4 {
            full.min(self.peak)
        } else {
            full
        }
    }
}

/// The RPC reports minima. When some zero bids clear a hot account while
/// others stall, even the maximum of those minima may remain zero. A recent
/// miss can enable a bounded lookup. It cannot supply a price on its own.
pub(super) fn zero_miss(
    last: Option<u64>,
    sent: u64,
    seen: u64,
    target: u8,
    price: u64,
) -> Option<u64> {
    let deadline = u64::from(target);
    if price == 0
        && seen
            .checked_sub(sent)
            .is_some_and(|delay| (deadline..=deadline + 4).contains(&delay))
    {
        last.max(Some(seen))
    } else {
        last
    }
}

pub(super) fn check_zero_floor(
    now: u64,
    miss: Option<u64>,
    latest_zero: Option<u64>,
    floor: u64,
) -> bool {
    floor == 0
        && miss
            .and_then(|s| now.checked_sub(s))
            .is_some_and(|age| age < 12)
        && latest_zero
            .and_then(|s| now.checked_sub(s))
            .is_some_and(|age| age < 8)
}

/// Both distinct signatures must still be recent when a cached result is
/// consumed. Price zero on either wire vetoes the estimate.
pub(super) fn confirmed_hint(now: u64, a: (u64, u64), b: (u64, u64)) -> u64 {
    if now.checked_sub(a.0).is_some_and(|age| age < 4)
        && now.checked_sub(b.0).is_some_and(|age| age < 4)
    {
        a.1.min(b.1)
    } else {
        0
    }
}
