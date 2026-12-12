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
