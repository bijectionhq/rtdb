use ::store::order::prefix_successor;
use rtdb_index::branches::{
    BranchIndex, BranchView,
    store::{KeyRange, Projection, StoreEntry, StoreRead},
};
use rtdb_types::{
    Result,
    rtdb_v1::{At, Basis, Layer, MAIN_BRANCH},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    ADDRESS_CLOSE_ORDINAL_BASE, ClosureRoute, FactClosePolicy, LogicalFactId, QUEUE, ROOT,
    StoreStamp, append_position,
};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactCloseRetirementRequest {
    pub original: [u8; 16],
    pub source: ClosureRoute,
    pub id: LogicalFactId,
    pub first_micros: i64,
    pub first_version: u64,
    pub first_ordinal: u64,
    pub at: u64,
    pub retire_ns: u64,
}

/// The immutable Original control rows as seen at the caller's exact retained cut.
#[derive(Clone, PartialEq, Eq)]
pub struct OriginalFactClose {
    request: FactCloseRetirementRequest,
    policy_sha256: [u8; 32],
    hold_cutoff_ns: u64,
}

impl OriginalFactClose {
    pub fn request(&self) -> &FactCloseRetirementRequest {
        &self.request
    }

    pub fn policy_sha256(&self) -> [u8; 32] {
        self.policy_sha256
    }

    pub fn hold_cutoff_ns(&self) -> u64 {
        self.hold_cutoff_ns
    }

    pub fn authenticate(
        index: &BranchIndex,
        request: FactCloseRetirementRequest,
    ) -> Result<Option<Self>> {
        let head = index.head();
        if request.original != head.basis.incarnation()
            || request.source.world != ROOT
            || request.first_version == 0
            || request.first_version > request.at
            || request.at > head.basis.position()
            || request.first_ordinal < ADDRESS_CLOSE_ORDINAL_BASE
        {
            return Ok(None);
        }
        index.require_local_custody()?;
        let basis = Basis::new(request.original, request.at);
        let written = Basis::new(request.original, request.first_version);
        let view = index.view(
            MAIN_BRANCH,
            At::Exactly(basis),
            Layer::Merged,
            head.system_time,
        )?;
        let stamp = StoreStamp {
            micros: request.first_micros,
            version: request.first_version,
        };
        let ordinal = request.first_ordinal;
        let marker_prefix = request.source.fact_marker_prefix(&request.id);
        let mut marker_key = marker_prefix.clone();
        append_position(&mut marker_key, stamp, ordinal);
        let Some(marker) = first(
            &view,
            KeyRange {
                end: prefix_successor(&marker_prefix),
                start: marker_prefix,
            },
        )?
        else {
            return Ok(None);
        };
        if marker.key != marker_key
            || marker.written != written
            || marker.value.as_deref() != Some(&[][..])
        {
            return Ok(None);
        }

        let mut queue_key = request.source.namespace_at_relation(QUEUE);
        append_position(&mut queue_key, stamp, ordinal);
        let input = [
            request.source.queue_source().as_slice(),
            request.id.0.as_bytes(),
        ]
        .concat();
        if exact(&view, queue_key, written)?.as_deref() != Some(input.as_slice()) {
            return Ok(None);
        }

        let mut policy_key = request.source.fact_policy_prefix(&request.id);
        append_position(&mut policy_key, stamp, ordinal);
        let Some(policy_bytes) = exact(&view, policy_key, written)? else {
            return Ok(None);
        };
        let policy = FactClosePolicy::decode(&policy_bytes)?;
        let hold_cutoff_ns = stamp
            .micros
            .checked_add(policy.hold_window_micros)
            .and_then(|cutoff| u64::try_from(cutoff).ok())
            .and_then(|cutoff| cutoff.checked_mul(1_000));
        let Some(hold_cutoff_ns) = hold_cutoff_ns.filter(|&cutoff| cutoff <= request.retire_ns)
        else {
            return Ok(None);
        };
        if policy.audit.is_none() || stamp.micros < 0 {
            return Ok(None);
        }
        let mut hash = Sha256::new();
        hash.update(b"bijection.owned.fact-close-policy.v1\0");
        hash.update(policy_bytes);
        Ok(Some(Self {
            request,
            policy_sha256: hash.finalize().into(),
            hold_cutoff_ns,
        }))
    }
}

fn first(view: &BranchView<'_>, range: KeyRange) -> Result<Option<StoreEntry>> {
    Ok(view
        .store_page(&StoreRead {
            range,
            after: None,
            limit: 1,
            projection: Projection::Values,
            filter: None,
            reverse: false,
        })?
        .entries
        .into_iter()
        .next())
}

fn exact(view: &BranchView<'_>, key: Vec<u8>, written: Basis) -> Result<Option<Vec<u8>>> {
    let range = KeyRange {
        start: key.clone(),
        end: Some([key.as_slice(), &[0]].concat()),
    };
    Ok(first(view, range)?
        .filter(|entry| entry.key == key && entry.written == written)
        .and_then(|entry| entry.value))
}
