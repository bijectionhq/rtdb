use std::num::NonZeroU64;

use rtdb_typed::fence::{
    FenceClaim, FenceId, FenceIncarnation, FenceKey, FenceNamespace, FenceRefusal, FenceState,
    FenceValue,
};
use rtdb_value::{coord::Version, error::Result};

use super::{array, invalid, proto, required};
use crate::transact::FencePremises;

pub(super) fn id(fence: FenceId) -> proto::FenceId {
    proto::FenceId {
        namespace: Some(fence.namespace.0.to_vec()),
        key: Some(fence.key.bytes().to_vec()),
    }
}

pub(super) fn id_of(message: Option<proto::FenceId>) -> Result<FenceId> {
    let message = required(message, "the fence id")?;
    Ok(FenceId {
        namespace: FenceNamespace(array(
            required(message.namespace, "fence namespace")?,
            "fence namespace",
        )?),
        key: FenceKey::from_bytes(array(required(message.key, "fence key")?, "fence key")?),
    })
}

pub(crate) fn claim(claim: &FenceClaim) -> proto::FenceClaim {
    proto::FenceClaim {
        fence: Some(id(claim.fence)),
        value: claim.value.get(),
    }
}

pub(crate) fn claim_of(message: proto::FenceClaim) -> Result<FenceClaim> {
    Ok(FenceClaim {
        fence: id_of(message.fence)?,
        value: NonZeroU64::new(message.value)
            .ok_or_else(|| invalid("A fence claim's value must be positive"))?,
    })
}

pub(crate) fn state(state: &FenceState) -> proto::FenceState {
    use proto::fence_state::Value;
    proto::FenceState {
        fence: Some(id(state.fence)),
        raised_at: Some(state.raised_at.0),
        value: Some(match state.value {
            FenceValue::At(at) => Value::At(at.get()),
            FenceValue::Sealed => Value::Sealed(proto::Empty {}),
        }),
    }
}

pub(crate) fn state_of(message: proto::FenceState) -> Result<FenceState> {
    use proto::fence_state::Value;
    let fence = id_of(message.fence)?;
    let at = message
        .raised_at
        .filter(|at| *at > 0)
        .ok_or_else(|| invalid("A fence state needs a positive change version"))?;
    let value = match required(message.value, "a fence state value")? {
        Value::At(value) => {
            FenceValue::at(value).ok_or_else(|| invalid("A fence state value must be positive"))?
        }
        Value::Sealed(_) => FenceValue::Sealed,
    };
    Ok(FenceState {
        fence,
        value,
        raised_at: Version(at),
    })
}

pub(crate) fn premises(value: &FencePremises) -> Option<proto::FencePremises> {
    (!value.is_empty()).then(|| proto::FencePremises {
        claims: value.claims.iter().map(claim).collect(),
        expected_incarnation: value
            .expected_incarnation
            .map(|incarnation| incarnation.bytes().to_vec()),
    })
}

pub(crate) fn premises_of(message: Option<proto::FencePremises>) -> Result<FencePremises> {
    let Some(message) = message else {
        return Ok(FencePremises::default());
    };
    let expected_incarnation = message
        .expected_incarnation
        .map(|bytes| array(bytes, "expected fence incarnation").map(FenceIncarnation::from_bytes))
        .transpose()?;
    Ok(FencePremises {
        claims: message
            .claims
            .into_iter()
            .map(claim_of)
            .collect::<Result<_>>()?,
        expected_incarnation,
    })
}

pub(crate) fn refusal(value: FenceRefusal) -> proto::FenceRefusal {
    use proto::fence_refusal::{Cause, Fenced, fenced::Current};
    let cause = match value {
        FenceRefusal::FencesUnenrolled { .. } => Cause::Unenrolled(proto::Empty {}),
        FenceRefusal::FencesUnconfirmed { .. } => Cause::Unconfirmed(proto::Empty {}),
        FenceRefusal::Fenced { current, .. } => Cause::Fenced(match current {
            Some(FenceState {
                value, raised_at, ..
            }) => Fenced {
                current: Some(match value {
                    FenceValue::At(at) => Current::At(at.get()),
                    FenceValue::Sealed => Current::Sealed(proto::Empty {}),
                }),
                raised_at: Some(raised_at.0),
            },
            None => Fenced {
                current: None,
                raised_at: None,
            },
        }),
    };
    proto::FenceRefusal {
        fence: Some(id(value.fence())),
        cause: Some(cause),
    }
}

pub(crate) fn refusal_of(message: proto::FenceRefusal) -> Result<FenceRefusal> {
    use proto::fence_refusal::{Cause, fenced::Current};
    let fence = id_of(message.fence)?;
    Ok(match required(message.cause, "the fence refusal cause")? {
        Cause::Unconfirmed(_) => FenceRefusal::FencesUnconfirmed { fence },
        Cause::Unenrolled(_) => FenceRefusal::FencesUnenrolled { fence },
        Cause::Fenced(fenced) => {
            let current = match (fenced.current, fenced.raised_at) {
                (None, None) => None,
                (Some(value), Some(raised_at)) if raised_at > 0 => {
                    let value = match value {
                        Current::At(value) => FenceValue::at(value)
                            .ok_or_else(|| invalid("A fence value must be positive"))?,
                        Current::Sealed(_) => FenceValue::Sealed,
                    };
                    Some(FenceState {
                        fence,
                        value,
                        raised_at: Version(raised_at),
                    })
                }
                _ => {
                    return Err(invalid(
                        "A present fence outcome requires its value and change version",
                    ));
                }
            };
            FenceRefusal::Fenced { fence, current }
        }
    })
}
