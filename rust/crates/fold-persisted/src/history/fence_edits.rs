//! The fence edits ordered at home, folded by each owner.

use std::collections::BTreeSet;

use prost::Message;
use rtdb_typed::fence::{
    FenceId, FenceIncarnation, FenceKey, FenceLineage, FenceNamespace, FenceRegister, FenceSpan,
    FenceState, FenceUpper, FenceValue, FenceWrite, LineageStamp,
};
use rtdb_value::{
    coord::Version,
    error::Result,
    schema::{Schema, SchemaId},
};

use super::{
    fence_floors::{fixed, issuer_of, issuer_to_wire, stamp_of},
    snapshots::{invalid, malformed},
};
use crate::{
    proto::{self, fence_edits as wire, fence_floors},
    schemas::{FENCE_EDITS_ID, FENCE_EDITS_NAME},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FenceEdits {
    namespace: FenceNamespace,
    incarnation: FenceIncarnation,
    operations: Vec<FenceWrite>,
}

pub struct FoldedFences {
    pub register: FenceRegister,
    pub changed: bool,
    pub states: Vec<FenceState>,
}

impl FenceEdits {
    pub fn new(
        namespace: FenceNamespace,
        incarnation: FenceIncarnation,
        operations: Vec<FenceWrite>,
    ) -> Option<Self> {
        if operations.iter().any(|op| matches!(op, FenceWrite::OperatorSeal { .. }))
            && !matches!(operations.as_slice(), [FenceWrite::OperatorSeal { namespace: target }] if *target == namespace)
        {
            return None;
        }
        (!operations.is_empty()).then_some(Self {
            namespace,
            incarnation,
            operations,
        })
    }

    pub fn namespace(&self) -> FenceNamespace {
        self.namespace
    }
    pub fn incarnation(&self) -> FenceIncarnation {
        self.incarnation
    }
    pub fn operations(&self) -> &[FenceWrite] {
        &self.operations
    }

    /// Apply an already admitted home decision to the prior register as one value.
    pub fn fold(&self, before: &FenceRegister, at: Version) -> Result<FoldedFences> {
        let mut register = before.clone();
        let mut changed = false;
        let mut keys = BTreeSet::new();
        for operation in &self.operations {
            if let FenceWrite::Stamp { stamp, ledger: true } = operation
                && stamp.issuer().lineage.ledger != self.incarnation.database
            {
                return Err(invalid("A fence ledger stamp must be written in its own ledger database"));
            }
            if let FenceWrite::Raise { key, .. } = operation {
                keys.insert(*key);
            }
            let Some(ledger) = operation.ledger() else {
                changed |= register.seal_namespace(self.namespace, at);
                continue;
            };
            changed |= register
                .record_issuer(self.namespace, operation)
                .map_err(|_| invalid("A fence edit's issuer cannot advance the local floor"))?;
            if let Some(issuer) = operation.issuer() {
                changed |= register.mark_enrolled(self.namespace, ledger, issuer)
                    .map_err(|_| invalid("A fence edit conflicts with the enrolled issuer"))?;
            }
            // A whole seal dominates an enrolling raise without creating another entry.
            if matches!(operation, FenceWrite::Raise { key, .. } if register.get(FenceId { namespace: self.namespace, key: *key })
                .is_some_and(|state| state.value == FenceValue::Sealed))
            {
                continue;
            }
            if !register.is_enrolled(self.namespace, ledger) {
                return Err(invalid("An enrolling fence raise has no issuer"));
            }
            if let Some(mutation) = operation.mutation() {
                changed |= register.apply(self.namespace, mutation, self.incarnation, at);
            }
        }
        let states = keys
            .into_iter()
            .map(|key| {
                register
                    .get(FenceId {
                        namespace: self.namespace,
                        key,
                    })
                    .ok_or_else(|| invalid("A folded raise has no resulting fence"))
            })
            .collect::<Result<_>>()?;
        Ok(FoldedFences {
            register,
            changed,
            states,
        })
    }
}

impl Schema for FenceEdits {
    const NAME: &'static str = FENCE_EDITS_NAME;
    const ID: SchemaId = FENCE_EDITS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::FenceEdits {
            namespace: Some(self.namespace.0.to_vec()),
            incarnation: Some(self.incarnation.bytes().to_vec()),
            operations: self.operations.iter().map(encode_fence_operation).collect(),
        }
        .encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = proto::FenceEdits::decode(bytes).map_err(malformed)?;
        let namespace = FenceNamespace(fixed(message.namespace.as_deref())?);
        let incarnation = FenceIncarnation::from_bytes(fixed(message.incarnation.as_deref())?);
        let operations = message
            .operations
            .into_iter()
            .map(decode_fence_operation)
            .collect::<Result<_>>()?;
        Self::new(namespace, incarnation, operations)
            .ok_or_else(|| invalid("A fence edit section has no operations"))
    }
}

pub fn encode_fence_operation(operation: &FenceWrite) -> wire::Operation {
    use wire::operation::Kind;
    let kind = match operation {
        FenceWrite::Raise {
            key,
            value,
            issued_under,
        } => Kind::Raise(wire::Raise {
            key: Some(key.bytes().to_vec()),
            issued_under: issued_under.map(issuer_to_wire),
            value: Some(match value {
                FenceValue::At(at) => wire::raise::Value::At(at.get()),
                FenceValue::Sealed => wire::raise::Value::Sealed(fence_floors::Sealed {}),
            }),
        }),
        FenceWrite::Seal { span, issued_under } => Kind::Seal(wire::Seal {
            from: Some(span.from().bytes().to_vec()),
            issued_under: Some(issuer_to_wire(*issued_under)),
            upper: Some(match span.upper() {
                FenceUpper::To(to) => wire::seal::Upper::To(to.bytes().to_vec()),
                FenceUpper::IdEnd => wire::seal::Upper::IdEnd(fence_floors::Sealed {}),
            }),
        }),
        FenceWrite::Confirm {
            lineage,
            issued_under,
        } => Kind::Confirm(wire::Confirm {
            lineage: Some(lineage.bytes().to_vec()),
            issued_under: Some(issuer_to_wire(*issued_under)),
        }),
        FenceWrite::Stamp { stamp, .. } => Kind::Stamp(stamp_to_wire(stamp)),
        FenceWrite::OperatorSeal { namespace } => Kind::OperatorSealFenceRange(wire::OperatorSealFenceRange {
            namespace: namespace.0.to_vec(),
            id_end: Some(fence_floors::Sealed {}),
        }),
    };
    let ledger_stamp = matches!(operation, FenceWrite::Stamp { ledger: true, .. });
    wire::Operation { kind: Some(kind), ledger_stamp }
}

fn stamp_to_wire(stamp: &LineageStamp) -> fence_floors::Stamp {
    fence_floors::Stamp {
        issuer: Some(issuer_to_wire(stamp.issuer())),
        sealed_ids: stamp.sealed_ids().iter().map(|id| id.0.to_vec()).collect(),
        sealed_below: Some(stamp.sealed_below().bytes().to_vec()),
    }
}

pub fn decode_fence_operation(operation: wire::Operation) -> Result<FenceWrite> {
    use wire::operation::Kind;
    if operation.ledger_stamp && !matches!(&operation.kind, Some(Kind::Stamp(_))) {
        return Err(invalid("Only a lineage stamp can be a ledger stamp"));
    }
    Ok(
        match operation
            .kind
            .ok_or_else(|| invalid("A fence operation must name its kind"))?
        {
            Kind::Raise(raise) => {
                let key = FenceKey::from_bytes(fixed(raise.key.as_deref())?);
                let issued_under = raise
                    .issued_under
                    .as_ref()
                    .map(|issuer| issuer_of(Some(issuer)))
                    .transpose()?;
                let value = match raise.value {
                    Some(wire::raise::Value::At(at)) => FenceValue::at(at)
                        .ok_or_else(|| invalid("A fence raise must be positive"))?,
                    Some(wire::raise::Value::Sealed(_)) => FenceValue::Sealed,
                    None => return Err(invalid("A fence raise must name its value")),
                };
                FenceWrite::Raise {
                    key,
                    value,
                    issued_under,
                }
            }
            Kind::Seal(seal) => {
                let from = FenceLineage::from_bytes(fixed(seal.from.as_deref())?);
                let upper = match &seal.upper {
                    Some(wire::seal::Upper::To(to)) => {
                        FenceUpper::To(FenceLineage::from_bytes(fixed(Some(to))?))
                    }
                    Some(wire::seal::Upper::IdEnd(_)) => FenceUpper::IdEnd,
                    None => return Err(invalid("A fence seal must name its upper bound")),
                };
                let span = FenceSpan::new(from, upper).ok_or_else(|| {
                    invalid("A fence seal must cover a nonempty range of one ledger")
                })?;
                FenceWrite::Seal {
                    span,
                    issued_under: issuer_of(seal.issued_under.as_ref())?,
                }
            }
            Kind::Confirm(confirm) => FenceWrite::Confirm {
                lineage: FenceLineage::from_bytes(fixed(confirm.lineage.as_deref())?),
                issued_under: issuer_of(confirm.issued_under.as_ref())?,
            },
            Kind::Stamp(stamp) => FenceWrite::Stamp {
                stamp: stamp_of(&stamp)?,
                ledger: operation.ledger_stamp,
            },
            Kind::OperatorSealFenceRange(seal) => {
                if seal.id_end.is_none() {
                    return Err(invalid("An operator fence seal requires IdEnd"));
                }
                FenceWrite::OperatorSeal { namespace: FenceNamespace(fixed(Some(&seal.namespace))?) }
            }
        },
    )
}

#[cfg(test)]
mod tests;
