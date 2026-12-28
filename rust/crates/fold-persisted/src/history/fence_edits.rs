//! The fence edits ordered at home, folded by each owner.

use std::collections::BTreeSet;

use prost::Message;
use rtdb_typed_model::fence::{
    FenceId, FenceIncarnation, FenceKey, FenceLineage, FenceNamespace, FenceRegister, FenceSpan, FenceState, FenceUpper,
    FenceValue, FenceWrite, LineageStamp,
};
use rtdb_storage_encoding::{coord::Version, schema::{Schema, SchemaId}};
use rtdb_value::error::Result;

use super::{
    fence_floors::{issuer_of, issuer_to_wire, stamp_of},
    snapshots::{invalid, malformed, SNAPSHOT},
};
use rtdb_tx_contract::fold::{fence_edits as wire, fence_floors};
use crate::{
    schemas::{FENCE_EDITS_ID, FENCE_EDITS_NAME},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod turn;

#[path = "fence_edits_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_edits_step;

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
        fence_edits_step::has_edits(operations.len()).then_some(Self {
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
            if let FenceWrite::Raise { key, .. } = operation {
                keys.insert(*key);
            }
            let edit = self.fold_operation(&mut register, operation, at)?;
            changed = fence_edits_step::changed(changed, edit);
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

    fn fold_operation(&self, register: &mut FenceRegister, operation: &FenceWrite, at: Version) -> Result<bool> {
        let changed = self.fold_issuer(register, operation)?;
        // A whole seal dominates an enrolling raise without creating another entry.
        let sealed = matches!(operation, FenceWrite::Raise { key, .. } if fence_edits_step::sealed(
            register.get(FenceId { namespace: self.namespace, key: *key }).map(|state| state.value == FenceValue::Sealed)
        ));
        match turn::turn(sealed, register.is_enrolled(self.namespace, operation.ledger())) {
            turn::Turn::Dominated => return Ok(changed),
            turn::Turn::Unenrolled => return Err(invalid("An enrolling fence raise has no issuer")),
            turn::Turn::Applies => {}
        }
        let applied = operation.mutation().is_some_and(|mutation| register.apply(self.namespace, mutation, self.incarnation, at));
        Ok(fence_edits_step::changed(changed, applied))
    }

    fn fold_issuer(&self, register: &mut FenceRegister, operation: &FenceWrite) -> Result<bool> {
        if let FenceWrite::Stamp { stamp, ledger } = operation
            && fence_edits_step::misplaced(*ledger, stamp.issuer().lineage.ledger == self.incarnation.database)
        {
            return Err(invalid("A fence ledger stamp must be written in its own ledger database"));
        }
        let recorded = register.record_issuer(self.namespace, operation)
            .map_err(|_| invalid("A fence edit's issuer cannot advance the local floor"))?;
        let enrolled = operation.issuer().map(|issuer| {
            register.mark_enrolled(self.namespace, operation.ledger(), issuer)
                .map_err(|_| invalid("A fence edit conflicts with the enrolled issuer"))
        }).transpose()?;
        Ok(fence_edits_step::issuer_changed(recorded, enrolled))
    }
}

impl Schema for FenceEdits {
    const NAME: &'static str = FENCE_EDITS_NAME;
    const ID: SchemaId = FENCE_EDITS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(rtdb_tx_contract::fold::FenceEdits {
            namespace: Some(self.namespace.0.to_vec()),
            incarnation: Some(self.incarnation.bytes().to_vec()),
            operations: self.operations.iter().map(encode_fence_operation).collect(),
        }
        .encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = rtdb_tx_contract::fold::FenceEdits::decode(bytes).map_err(malformed)?;
        let namespace = FenceNamespace(SNAPSHOT.fixed(message.namespace.as_deref(), "the fence edits' namespace")?);
        let incarnation = FenceIncarnation::from_bytes(SNAPSHOT.fixed(message.incarnation.as_deref(), "the fence edits' incarnation")?);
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
    };
    wire::Operation { kind: Some(kind), ledger_stamp: ledger_field(operation) }
}

fn ledger_field(operation: &FenceWrite) -> Option<bool> {
    fence_edits_step::ledger_field(match operation {
        FenceWrite::Stamp { ledger, .. } => Some(*ledger),
        FenceWrite::Raise { .. } | FenceWrite::Seal { .. } | FenceWrite::Confirm { .. } => None,
    })
}

fn stamp_to_wire(stamp: &LineageStamp) -> fence_floors::Stamp {
    fence_floors::Stamp {
        issuer: Some(issuer_to_wire(stamp.issuer())),
        sealed_ids_count: fence_edits_step::sealed_count(stamp.sealed_ids().len()),
        sealed_ids: stamp.sealed_ids().iter().map(|id| id.0.to_vec()).collect(),
        sealed_below: Some(stamp.sealed_below().bytes().to_vec()),
    }
}

pub fn decode_fence_operation(operation: wire::Operation) -> Result<FenceWrite> {
    use wire::operation::Kind;
    let ledger_stamp = SNAPSHOT.required(operation.ledger_stamp, "whether a fence operation is a ledger stamp")?;
    if !fence_edits_step::valid_flag(ledger_stamp, matches!(&operation.kind, Some(Kind::Stamp(_)))) {
        return Err(invalid("Only a lineage stamp can be a ledger stamp"));
    }
    Ok(
        match operation
            .kind
            .ok_or_else(|| invalid("A fence operation must name its kind"))?
        {
            Kind::Raise(raise) => decode_raise(raise)?,
            Kind::Seal(seal) => decode_seal(seal)?,
            Kind::Confirm(confirm) => FenceWrite::Confirm {
                lineage: FenceLineage::from_bytes(SNAPSHOT.fixed(confirm.lineage.as_deref(), "a fence confirmation's lineage")?),
                issued_under: issuer_of(confirm.issued_under.as_ref())?,
            },
            Kind::Stamp(stamp) => FenceWrite::Stamp {
                stamp: stamp_of(&stamp)?,
                ledger: ledger_stamp,
            },
        },
    )
}

fn decode_raise(raise: wire::Raise) -> Result<FenceWrite> {
    let key = FenceKey::from_bytes(SNAPSHOT.fixed(raise.key.as_deref(), "a fence raise's key")?);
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
    Ok(FenceWrite::Raise {
        key,
        value,
        issued_under,
    })
}

fn decode_seal(seal: wire::Seal) -> Result<FenceWrite> {
    let from = FenceLineage::from_bytes(SNAPSHOT.fixed(seal.from.as_deref(), "a fence seal's lower bound")?);
    let upper = match &seal.upper {
        Some(wire::seal::Upper::To(to)) => {
            FenceUpper::To(FenceLineage::from_bytes(SNAPSHOT.fixed(Some(to), "a fence seal's upper bound")?))
        }
        Some(wire::seal::Upper::IdEnd(_)) => FenceUpper::IdEnd,
        None => return Err(invalid("A fence seal must name its upper bound")),
    };
    let span = FenceSpan::new(from, upper).ok_or_else(|| {
        invalid("A fence seal must cover a nonempty range of one ledger")
    })?;
    Ok(FenceWrite::Seal {
        span,
        issued_under: issuer_of(seal.issued_under.as_ref())?,
    })
}

#[cfg(test)]
mod tests;
