use std::{collections::BTreeSet, fmt};

use rtdb_index::store::{StoreStamp, StoreView, StoreWrite, closure_fence::{CLOSED, EPOCH, EPOCH_CLOSE_ROUTES, EPOCH_CLOSE_WINDOW, FACT_CLOSED, FACT_CLOSE_LOG, FACT_CLOSE_POLICY, FACT_CLOSE_ROUTES, PendingClosure, QUEUE, SCAN_ROUTES, is_contribution_key, owns_address_key}, store_table};

use super::{Effect, FoldMeta, FoldMetaEffect, HeadState, Lookup, ReadSet, receipts::lookup_view, state::View};
use rtdb_types::{Anomaly, Result, rtdb_v1::{Basis, Claim, ClaimEvidence, ClaimVerifier}};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const ROOT: [u8; 16] = [0; 16];
const STORE_FAMILY: u8 = 32;
const ADDRESS_CLOSE_ORDINAL_BASE: u64 = 1 << 63;
const CLOSE_SOURCE_BYTES: usize = 48;
const MAX_CLOSE_ROUTES: usize = 256;
const EPOCH_INPUT_BYTES: usize = CLOSE_SOURCE_BYTES + 32 + 8;
const FACT_INPUT_BYTES: usize = CLOSE_SOURCE_BYTES + LogicalFactId::WIDTH;
const MAX_EPOCH_EXCLUSIONS: usize = 262_144;
pub(super) mod marker;
pub(super) mod backfill;
pub(super) mod presence_fold;
mod retirement;
pub(super) mod scan;
pub(super) mod settlement;
mod survivor;
pub use retirement::{EpochCloseRetirementRequest, EpochRetirementProfile, FactCloseFollowup, FactCloseRetirementRequest, OriginalEpochClose, OriginalFactClose};
pub use scan::{EpochPredecessorRoster, NativeClosureCoverage};
pub use survivor::{OriginalClosureRequest, OriginalNativeReadiness};

impl OriginalFactClose {
    pub fn authenticate_at(head: &HeadState, reads: &ReadSet, request: &FactCloseRetirementRequest) -> Result<Lookup<Option<Self>>> {
        lookup_view(reads, head, |view| Self::authenticate(view, request.clone()))
    }

    pub fn native_coverage_at_head(&self, head: &HeadState, reads: &ReadSet) -> Result<Lookup<Option<NativeClosureCoverage>>> {
        lookup_view(reads, head, |view| self.native_coverage(view))
    }
}

impl OriginalEpochClose {
    pub fn authenticate_at(head: &HeadState, reads: &ReadSet, request: &EpochCloseRetirementRequest) -> Result<Lookup<Option<Self>>> {
        lookup_view(reads, head, |view| Self::authenticate(view, request.clone()))
    }

    pub fn native_coverage_at_head(&self, head: &HeadState, reads: &ReadSet) -> Result<Lookup<Option<NativeClosureCoverage>>> {
        lookup_view(reads, head, |view| self.native_coverage(view))
    }
}

impl OriginalClosureRequest {
    pub fn native_readiness_at(
        &self, head: &HeadState, reads: &ReadSet, observed_at: u64, partition: [u8; 16],
    ) -> Result<Lookup<Option<OriginalNativeReadiness>>> {
        lookup_view(reads, head, |view| self.native_readiness(view, observed_at, partition))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ClosureRoute {
    pub partition: [u8; 16],
    pub world: [u8; 16],
    pub relation: [u8; 16],
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreAddressClose {
    pub family_token: [u8; 32],
    pub source: ClosureRoute,
    pub routes: Vec<ClosureRoute>,
    pub excluded_epochs: Vec<u64>,
    pub hold_window_micros: i64,
}

/// A lexically canonical Bijection identity. The authenticated Kernel binds
/// its logical relation allocation to the admitted physical closure route.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct LogicalFactId(String);

impl LogicalFactId {
    const WIDTH: usize = 67;

    fn canonical(bytes: &[u8]) -> bool {
        bytes.len() == Self::WIDTH && bytes.strip_prefix(b"a1_").is_some_and(|tail| {
            tail.iter().all(|&byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        })
    }
}

impl TryFrom<String> for LogicalFactId {
    type Error = Anomaly;

    fn try_from(text: String) -> Result<Self> {
        if !Self::canonical(text.as_bytes()) {
            return Err(Anomaly::incorrect("rtdb.store/fact-close-shape", "A fact close needs a canonical logical fact ID"));
        }
        Ok(Self(text))
    }
}

impl From<LogicalFactId> for String {
    fn from(id: LogicalFactId) -> Self { id.0 }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreFactClose {
    pub logical_fact_id: LogicalFactId,
    pub source: ClosureRoute,
    pub routes: Vec<ClosureRoute>,
    pub policy: FactClosePolicy,
}

/// Canonical policy from the Kernel declaration, stored beside its Original close.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactClosePolicy {
    hold_window_micros: i64,
    canonical_label: String,
    covering_member_tags: Vec<String>,
    #[serde(default)]
    audit: Option<FactCloseAudit>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    log_erasure: bool,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FactCloseAudit {
    id: String,
    destruction_label: Option<String>,
}

impl FactClosePolicy {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let policy: Self = serde_json::from_slice(bytes).map_err(|_| invalid_policy())?;
        policy.check()?;
        if policy.encode().as_slice() != bytes { return Err(invalid_policy()); }
        Ok(policy)
    }

    fn check(&self) -> Result<()> {
        if self.hold_window_micros <= 0 || self.canonical_label.is_empty()
            || self.covering_member_tags.iter().any(String::is_empty)
            || self.covering_member_tags.windows(2).any(|pair| pair[0] >= pair[1])
            || self.audit.as_ref().is_some_and(|audit| audit.id.is_empty())
            || (self.log_erasure && self.audit.is_none())
        {
            return Err(invalid_policy());
        }
        Ok(())
    }

    fn encode(&self) -> Vec<u8> {
        #[derive(Serialize)]
        struct Wire<'a> {
            hold_window_micros: i64,
            canonical_label: &'a str,
            covering_member_tags: &'a [String],
            #[serde(skip_serializing_if = "Option::is_none")]
            audit: Option<&'a FactCloseAudit>,
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            log_erasure: bool,
        }

        serde_json::to_vec(&Wire {
            hold_window_micros: self.hold_window_micros,
            canonical_label: &self.canonical_label,
            covering_member_tags: &self.covering_member_tags,
            audit: self.audit.as_ref(),
            log_erasure: self.log_erasure,
        }).expect("The policy contains only strings and integers")
    }
}

impl fmt::Debug for StoreFactClose {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("StoreFactClose").field("route_count", &self.routes.len()).finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreClose {
    Address(StoreAddressClose),
    Fact(StoreFactClose),
}

#[derive(Clone, Copy)]
pub(super) enum CloseBatch<'a> {
    Address(&'a [StoreAddressClose]),
    WithFacts(&'a [StoreClose]),
}

#[derive(Clone, Copy)]
enum Close<'a> {
    Address(&'a StoreAddressClose),
    Fact(&'a StoreFactClose),
}

impl StoreClose {
    pub fn check_batch(closes: &[Self]) -> Result<()> {
        check_batch(closes.iter().map(|close| match close {
            Self::Address(close) => Close::Address(close),
            Self::Fact(close) => Close::Fact(close),
        }))
    }
}

impl<'a> CloseBatch<'a> {
    fn entries(self) -> impl Iterator<Item = Close<'a>> {
        let (addresses, mixed) = match self {
            Self::Address(addresses) => (addresses, &[][..]),
            Self::WithFacts(mixed) => (&[][..], mixed),
        };
        addresses.iter().map(Close::Address).chain(mixed.iter().map(|close| match close {
            StoreClose::Address(close) => Close::Address(close),
            StoreClose::Fact(close) => Close::Fact(close),
        }))
    }

    pub(super) fn check(self) -> Result<()> {
        if matches!(self, Self::WithFacts(_)) && !self.entries().any(|close| matches!(close, Close::Fact(_))) {
            return Err(invalid_batch());
        }
        check_batch(self.entries())
    }
}

fn check_batch<'a>(closes: impl Iterator<Item = Close<'a>>) -> Result<()> {
    let mut slots = BTreeSet::new();
    let mut facts = BTreeSet::new();
    let mut exclusions = 0usize;
    for close in closes {
        let (source, routes, new_subject) = match close {
            Close::Address(close) => {
                if close.hold_window_micros <= 0 {
                    return Err(invalid_batch());
                }
                exclusions = exclusions.saturating_add(close.excluded_epochs.len());
                if exclusions > MAX_EPOCH_EXCLUSIONS
                    || close.excluded_epochs.windows(2).any(|pair| pair[0] >= pair[1])
                {
                    return Err(Anomaly::incorrect(
                        "rtdb.store/address-close-exclusions",
                        "Excluded epochs must be strictly ascending within each family and fit the close batch's dependency budget",
                    ));
                }
                (close.source, &close.routes, slots.insert((close.source.partition, close.family_token)))
            }
            Close::Fact(close) => {
                close.policy.check()?;
                (close.source, &close.routes, facts.insert(&close.logical_fact_id))
            }
        };
        let distinct: BTreeSet<_> = routes.iter().copied().collect();
        if source.world != ROOT || routes.len() > MAX_CLOSE_ROUTES || distinct.len() != routes.len() || !distinct.contains(&source) || !new_subject {
            return Err(invalid_batch());
        }
    }
    if slots.is_empty() && facts.is_empty() { return Err(invalid_batch()); }
    Ok(())
}

impl fmt::Debug for StoreAddressClose {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("StoreAddressClose")
            .field("route_count", &self.routes.len())
            .finish_non_exhaustive()
    }
}

impl StoreAddressClose {
    pub fn check_batch(closes: &[Self]) -> Result<()> {
        CloseBatch::Address(closes).check()
    }

    fn epoch_key(&self) -> Vec<u8> {
        self.source.address_key(EPOCH, &self.family_token, &[])
    }

    fn selected_epoch(&self, prior: &StoreView<'_>) -> Result<u64> {
        let Some(held) = prior.store_value(&self.epoch_key())? else { return Ok(0); };
        held.try_into().map(u64::from_be_bytes).map_err(|_| invalid_epoch())
    }

    fn writes(&self, epoch: u64, stamp: StoreStamp, ordinal: u64) -> Result<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
        let next = epoch.checked_add(1).ok_or_else(invalid_epoch)?;
        let epoch_bytes = epoch.to_be_bytes();
        let position = stamp.encode();
        let closed = self.source.address_key(CLOSED, &self.family_token, &epoch_bytes);
        let window = self.source.address_key(EPOCH_CLOSE_WINDOW, &self.family_token, &epoch_bytes);
        let value = [position.as_slice(), &ordinal.to_be_bytes(), &self.source.relation, &self.hold_window_micros.to_be_bytes()].concat();
        let routes = self.source.address_key(EPOCH_CLOSE_ROUTES, &self.family_token, &epoch_bytes);
        let roster = self.source.encode_close_routes(stamp, ordinal, &self.routes);
        let mut writes = vec![
            (self.epoch_key(), Some(next.to_be_bytes().into())), (closed, Some(position.into())), (window, Some(value)),
            (routes, Some(roster)),
        ];
        let input = [self.source.queue_source().as_slice(), &self.family_token, &epoch_bytes].concat();
        writes.extend(queue_writes(&self.routes, stamp, ordinal, &input));
        Ok(writes)
    }
}

impl StoreFactClose {
    fn writes(&self, stamp: StoreStamp, ordinal: u64) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        let text = self.logical_fact_id.0.as_bytes();
        let mut marker = self.source.fact_marker_prefix(&self.logical_fact_id);
        append_position(&mut marker, stamp, ordinal);
        let mut policy = self.source.fact_policy_prefix(&self.logical_fact_id);
        append_position(&mut policy, stamp, ordinal);
        let mut roster = self.source.fact_routes_prefix(&self.logical_fact_id);
        append_position(&mut roster, stamp, ordinal);
        let mut routes = self.routes.clone();
        routes.sort_unstable();
        let routes = routes.into_iter().flat_map(ClosureRoute::queue_source).collect();
        let input = [self.source.queue_source().as_slice(), text].concat();
        let mut writes = vec![(marker, Some(Vec::new())), (policy, Some(self.policy.encode())), (roster, Some(routes))];
        if self.policy.log_erasure {
            let mut db_log = self.source.namespace_at_relation(FACT_CLOSE_LOG);
            append_position(&mut db_log, stamp, ordinal);
            writes.push((db_log, Some(text.to_vec())));
        }
        writes.extend(queue_writes(&self.routes, stamp, ordinal, &input));
        writes
    }
}

fn queue_writes<'a>(routes: &'a [ClosureRoute], stamp: StoreStamp, ordinal: u64, input: &'a [u8])
    -> impl Iterator<Item = (Vec<u8>, Option<Vec<u8>>)> + 'a
{
    routes.iter().map(move |route| {
        let mut key = route.namespace_at_relation(QUEUE);
        append_position(&mut key, stamp, ordinal);
        (key, Some(input.to_vec()))
    })
}

impl ClosureRoute {
    fn encode_close_routes(self, stamp: StoreStamp, ordinal: u64, routes: &[Self]) -> Vec<u8> {
        let mut routes = routes.to_vec();
        routes.sort_unstable();
        let mut value = Vec::new();
        append_position(&mut value, stamp, ordinal);
        value.extend_from_slice(&self.relation);
        for route in routes {
            value.extend_from_slice(&route.queue_source());
        }
        value
    }

    fn decode_close_routes(self, stamp: StoreStamp, ordinal: u64, value: &[u8]) -> Option<Vec<Self>> {
        let mut prefix = Vec::new();
        append_position(&mut prefix, stamp, ordinal);
        prefix.extend_from_slice(&self.relation);
        self.decode_route_vector(value.strip_prefix(prefix.as_slice())?)
    }

    fn decode_route_vector(self, value: &[u8]) -> Option<Vec<Self>> {
        let (encoded, rest) = value.as_chunks::<CLOSE_SOURCE_BYTES>();
        if !rest.is_empty() || encoded.len() > MAX_CLOSE_ROUTES {
            return None;
        }
        let routes: Vec<Self> = encoded.iter().map(|route| Self {
            partition: route[..16].try_into().expect("fixed partition width"),
            world: route[16..32].try_into().expect("fixed world width"),
            relation: route[32..].try_into().expect("fixed relation width"),
        }).collect();
        if routes.windows(2).any(|pair| pair[0] >= pair[1]) || routes.binary_search(&self).is_err() {
            return None;
        }
        Some(routes)
    }

    fn fact_marker_prefix(self, id: &LogicalFactId) -> Vec<u8> {
        let mut key = self.namespace(FACT_CLOSED);
        segment(&mut key, id.0.as_bytes());
        key
    }

    fn fact_policy_prefix(self, id: &LogicalFactId) -> Vec<u8> {
        self.fact_companion_prefix(FACT_CLOSE_POLICY, id)
    }

    fn fact_routes_prefix(self, id: &LogicalFactId) -> Vec<u8> {
        self.fact_companion_prefix(FACT_CLOSE_ROUTES, id)
    }

    fn fact_companion_prefix(self, namespace: &[u8], id: &LogicalFactId) -> Vec<u8> {
        let mut key = self.namespace_at_relation(namespace);
        segment(&mut key, id.0.as_bytes());
        key
    }

    fn queue_source(self) -> [u8; CLOSE_SOURCE_BYTES] {
        let mut source = [0; CLOSE_SOURCE_BYTES];
        source[..16].copy_from_slice(&self.partition);
        source[16..32].copy_from_slice(&self.world);
        source[32..].copy_from_slice(&self.relation);
        source
    }

    fn scan_key(self, namespace: &[u8]) -> Vec<u8> {
        [namespace, &self.queue_source()].concat()
    }

    pub(super) fn place_prefix(self, family: u8) -> Vec<u8> {
        let mut key = Vec::new();
        key.extend_from_slice(&16u16.to_be_bytes());
        key.extend_from_slice(&self.partition);
        key.push(family);
        segment(&mut key, &self.world);
        key
    }

    pub(super) fn namespace(self, name: &[u8]) -> Vec<u8> {
        let mut key = self.place_prefix(STORE_FAMILY);
        segment(&mut key, name);
        key
    }

    pub(super) fn address_key(self, name: &[u8], family_token: &[u8; 32], suffix: &[u8]) -> Vec<u8> {
        let mut key = self.namespace(name);
        key.extend_from_slice(family_token);
        key.extend_from_slice(suffix);
        key
    }

    pub(super) fn namespace_at_relation(self, name: &[u8]) -> Vec<u8> {
        let mut key = self.namespace(name);
        segment(&mut key, &self.relation);
        key
    }
}

// Matches Bijection's Store segments. The stamp and ordinal are raw suffixes.
pub(super) fn segment(key: &mut Vec<u8>, bytes: &[u8]) {
    for &byte in bytes {
        key.push(byte);
        if byte == 0 {
            key.push(0xff);
        }
    }
    key.extend_from_slice(&[0, 1]);
}

fn append_position(key: &mut Vec<u8>, stamp: StoreStamp, ordinal: u64) {
    key.extend_from_slice(&stamp.encode());
    key.extend_from_slice(&ordinal.to_be_bytes());
}

pub(super) enum ClosePlan {
    Writes(Vec<(Vec<u8>, Option<Vec<u8>>)>),
    ClosedByOwnErasure,
}

pub(super) fn stage<'w>(
    prior: &StoreView<'_>, closes: CloseBatch<'_>, stamp: StoreStamp, written: impl Iterator<Item = &'w [u8]>,
) -> Result<ClosePlan> {
    let mut expanded = Vec::new();
    let mut pending = BTreeSet::new();
    let mut scan_routes = BTreeSet::new();
    for (index, close) in closes.entries().enumerate() {
        let ordinal = u64::try_from(index).ok().and_then(|index| ADDRESS_CLOSE_ORDINAL_BASE.checked_add(index))
            .ok_or_else(|| Anomaly::incorrect("rtdb.store/address-close-shape", "Address close ordinal exceeds the append's ordering space"))?;
        let routes = match close {
            Close::Address(close) => {
                let epoch = close.selected_epoch(prior)?;
                if close.excluded_epochs.binary_search(&epoch).is_ok() {
                    return Ok(ClosePlan::ClosedByOwnErasure);
                }
                expanded.extend(close.writes(epoch, stamp, ordinal)?);
                &close.routes
            }
            Close::Fact(close) => {
                expanded.extend(close.writes(stamp, ordinal));
                &close.routes
            }
        };
        for route in routes {
            pending.insert((route.partition, ordinal));
            scan_routes.insert(*route);
        }
    }
    let required = Basis::new(prior.cut().basis.database_id(), stamp.version);
    expanded.extend(pending.into_iter().map(|(partition, ordinal)| {
        let (key, value) = PendingClosure { partition, required, stamp, ordinal }.bytes();
        (key, Some(value))
    }));
    expanded.extend(scan_routes.into_iter().map(|route| (route.scan_key(SCAN_ROUTES), Some(required.database_id().to_vec()))));
    let distinct: BTreeSet<_> = expanded.iter().map(|(key, _)| key.as_slice()).collect();
    if distinct.len() != expanded.len() || written.into_iter().any(|key| distinct.contains(key)) {
        return Err(Anomaly::incorrect("rtdb.store/address-close-overlap", "The primary append overlaps receiver-owned address writes"));
    }
    Ok(ClosePlan::Writes(expanded))
}

pub(super) fn has_owned_effects(effects: &[Effect]) -> bool {
    effects.iter().filter_map(Effect::store_key).any(owns_address_key)
}

pub(super) fn changes_owned_store_table(meta: &FoldMeta, effects: &[Effect]) -> bool {
    meta.store_writer_fence_position().is_some() && effects.iter().any(|effect| {
        matches!(effect, Effect::Meta(FoldMetaEffect::Define { table, .. }) if *table == store_table())
    })
}

pub(super) fn has_protected_append_effects(effects: &[Effect]) -> bool {
    effects.iter().filter_map(Effect::store_key).any(|key| is_contribution_key(key) || scan::is_custody_observation_key(key)
        || settlement::is_settlement_key(key))
}

pub(super) fn check_contribution_writes(writes: &[StoreWrite]) -> Result<()> {
    for write in writes.iter().filter(|write| is_contribution_key(&write.key)) {
        let original_stamp = write.key.len().checked_sub(24).and_then(|offset| u32::try_from(offset).ok());
        let carrier_matches = marker::ContributionKey::open(&write.key).is_some_and(|pointer| {
            write.value.as_deref().and_then(|value| pointer.carrier(value)).is_some()
        });
        if original_stamp.is_none() || write.key_stamp != original_stamp || write.value_stamp.is_some()
            || write.value.as_deref().is_some_and(|value| value.starts_with(&[rtdb_index::store::BACKFILL_CARRIER]))
            || !carrier_matches
        {
            return Err(Anomaly::incorrect("rtdb.store/closure-contribution", "Closure inventory entries need immutable original publications"));
        }
    }
    Ok(())
}

pub(super) struct NoStoreClaims;

impl ClaimVerifier for NoStoreClaims {
    fn verify(&self, _: &Claim) -> Result<ClaimEvidence> {
        Err(Anomaly::fault("rtdb.store/address-close-replay", "Store address close replay admits only ordered byte guards"))
    }
}

fn invalid_batch() -> Anomaly {
    Anomaly::incorrect("rtdb.store/address-close-shape", "A close batch needs distinct Root subjects and distinct routes including each source")
}

fn invalid_policy() -> Anomaly {
    Anomaly::incorrect("rtdb.store/fact-close-policy", "Invalid canonical fact-close policy")
}

fn invalid_epoch() -> Anomaly {
    Anomaly::fault("rtdb.store/address-epoch", "Invalid ordered address epoch")
}
