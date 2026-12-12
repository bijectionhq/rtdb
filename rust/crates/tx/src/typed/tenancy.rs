//! Claims retained by a staged part and judged at ordered predecessors.

use rtdb_typed::tenancy::{TenancyClaim, TenancyRefusal};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind};

const STAGED_TENANCY_CLAIMS: &[u8] = b"\0rtdb/staged-tenancy-claims/v1\0";

/// Prepend a separately encoded claims section only for a part that carries claims.
pub(crate) fn stage_bytes(claims: &[TenancyClaim], body: Vec<u8>) -> Vec<u8> {
    if claims.is_empty() { return body; }
    let encoded = serde_json::to_vec(claims).expect("tenancy claims serialize as records of strings, bytes and numbers");
    [STAGED_TENANCY_CLAIMS, &(encoded.len() as u64).to_be_bytes(), &encoded, &body].concat()
}

pub(crate) fn open_stage(bytes: &[u8]) -> Option<(Vec<TenancyClaim>, &[u8])> {
    let Some(extended) = bytes.strip_prefix(STAGED_TENANCY_CLAIMS) else { return Some((Vec::new(), bytes)); };
    let (length, rest) = extended.split_first_chunk::<8>()?;
    let (claims, body) = rest.split_at_checked(usize::try_from(u64::from_be_bytes(*length)).ok()?)?;
    let claims: Vec<TenancyClaim> = serde_json::from_slice(claims).ok()?;
    if claims.is_empty() || claims.iter().any(|claim| {
        !(1..=rtdb_typed::model::MAX_KEY_BYTES).contains(&claim.family.len()) || claim.family.contains(&0)
    }) {
        return None;
    }
    Some((claims, body))
}

pub(crate) fn claim_refusal(refusal: TenancyRefusal) -> Anomaly {
    use rtdb_typed::errors;

    match refusal {
        TenancyRefusal::TenureChanged { current } => {
            let refused = Anomaly::from_code(errors::TENANCY_TENURE, "The claimed tenure no longer matches the ordered span");
            match current {
                Some((tenure, decision)) => refused.with_context("tenure", tenure.get().into())
                    .with_context("decision", serde_json::json!(decision)),
                None => refused,
            }
        }
        TenancyRefusal::Unseated => Anomaly::from_code(errors::TENANCY_UNSEATED, "The span is unseated in this incarnation"),
        TenancyRefusal::ClaimMissing => Anomaly::from_code(errors::TENANCY_CLAIM_MISSING, "The span requires a covering tenancy claim"),
        TenancyRefusal::ClaimOutside => Anomaly::from_code(errors::TENANCY_CLAIM_OUTSIDE, "A write lies outside the claimed spans of its family"),
        TenancyRefusal::MalformedMember => Anomaly::from_code(crate::errors::SLICE_COORDINATE_MALFORMED, "A sliced row requires a member coordinate"),
        TenancyRefusal::NotSliced => Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "A tenancy claim requires a sliced table"),
        _ => crate::transact::invalid_record(),
    }
}

const SEAT_OPERATIONS: &[u8] = b"\0rtdb/seat-operations/v1\0";

/// The ordered seat operands live beside the ordinary mutation protobuf.
pub(crate) fn seat_bytes(
    primary: &[rtdb_typed::submit::Mutation], alternative: &[rtdb_typed::submit::Mutation], body: Vec<u8>,
) -> Vec<u8> {
    use rtdb_typed::submit::Mutation;

    let seats: Vec<_> = [primary, alternative].into_iter().enumerate().flat_map(|(branch, ops)| {
        ops.iter().enumerate().filter_map(move |(ordinal, op)| match op {
            Mutation::SetTenancy(seat) => Some((branch, ordinal, seat)),
            _ => None,
        })
    }).collect();
    if seats.is_empty() { return body; }
    let encoded = serde_json::to_vec(&seats).expect("tenancy seat operands serialize as records of strings, bytes and numbers");
    [SEAT_OPERATIONS, &(encoded.len() as u64).to_be_bytes(), &encoded, &body].concat()
}

pub(crate) struct SeatOperations(Vec<(usize, usize, rtdb_typed::tenancy::SetTenancy)>);

pub(crate) fn open_seats(bytes: &[u8]) -> Option<(SeatOperations, &[u8])> {
    let Some(extended) = bytes.strip_prefix(SEAT_OPERATIONS) else { return Some((SeatOperations(Vec::new()), bytes)); };
    let (length, rest) = extended.split_first_chunk::<8>()?;
    let (seats, body) = rest.split_at_checked(usize::try_from(u64::from_be_bytes(*length)).ok()?)?;
    let seats: Vec<(usize, usize, rtdb_typed::tenancy::SetTenancy)> = serde_json::from_slice(seats).ok()?;
    if seats.is_empty() || seats.windows(2).any(|pair| (pair[0].0, pair[0].1) >= (pair[1].0, pair[1].1)) {
        return None;
    }
    Some((SeatOperations(seats), body))
}

impl SeatOperations {
    pub(crate) fn restore(
        self, primary: &mut Vec<rtdb_typed::submit::Mutation>,
        mut alternative: Option<&mut Vec<rtdb_typed::submit::Mutation>>,
    ) -> Option<()> {
        for (branch, ordinal, seat) in self.0 {
            let operations = match branch {
                0 => &mut *primary,
                1 => alternative.as_deref_mut()?,
                _ => return None,
            };
            if ordinal > operations.len() { return None; }
            operations.insert(ordinal, rtdb_typed::submit::Mutation::SetTenancy(seat));
        }
        Some(())
    }
}

pub(crate) fn seat_refusal(refusal: TenancyRefusal) -> Anomaly {
    use rtdb_typed::{errors, fence::FenceAuthorityRefusal};
    use rtdb_value::error::{ConflictKind, ForbiddenKind};

    let invalid = |message| Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message);
    match refusal {
        TenancyRefusal::Forbidden => Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
            "The sliced table belongs to a different namespace"),
        TenancyRefusal::IncarnationChanged => Anomaly::from_code(errors::INCARNATION_CHANGED, "The database incarnation changed"),
        TenancyRefusal::IncarnationRequired => invalid("SetTenancy requires the expected incarnation"),
        TenancyRefusal::LineageRequired | TenancyRefusal::Authority(FenceAuthorityRefusal::MissingIssuer) =>
            invalid("SetTenancy requires a cell issuer"),
        TenancyRefusal::Authority(FenceAuthorityRefusal::RegisterBehind) =>
            Anomaly::from_code(errors::FENCE_REGISTER_BEHIND, "The issued tenancy command is ahead of the cell's lineage register"),
        TenancyRefusal::LineageSuperseded | TenancyRefusal::Authority(_) =>
            Anomaly::from_code(errors::FENCE_LINEAGE_SUPERSEDED, "The issued tenancy command was superseded"),
        TenancyRefusal::ExpectMismatch => Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(),
            "The tenancy edit does not name the current spans"),
        TenancyRefusal::InvalidRanges | TenancyRefusal::SpanLimit => invalid("The selected tenancy edits do not form valid spans"),
        TenancyRefusal::PredecessorTooNew => crate::transact::invalid_record(),
        other => claim_refusal(other),
    }
}
