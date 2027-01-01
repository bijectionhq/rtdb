//! Shared planning and read operations for the passive SQL index plugins.

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use rtdb_schema_vocab::index_declaration::{IndexDeclaration, KindId};
use rtdb_index::{derive::sliced_entry_key, section::{IndexRead, ScanDirection, SignedEntry}};
use rtdb_plan::{AccessClaim, BinaryOp, CandidateIids, ClaimContext, ClaimShape, Expr, Fixed, ParameterIndex, SortExpr};
use rtdb_plan::index_read::{HeldSections, IndexAnswer, OrderedEntry, PartitionReadContext, ReadCharge};
use rtdb_storage_encoding::{id::Iid, index_key::{KeyRange, split_ordered_component}, order::OrderBound};
use {rtdb_value::{error::{Anomaly, Result}, time::TemporalBounds}, rtdb_storage_encoding::{order::{Direction, OwnedOrderKey}, value::Value}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod common_step;
use common_step::{self as step, FixedForm};

pub(crate) fn declarations<'a>(
    context: &'a ClaimContext<'_>, kind: KindId,
) -> impl Iterator<Item = &'a IndexDeclaration> {
    context.declarations.iter().filter(move |declaration| {
        step::declares(declaration.kind == kind, declaration.table == context.table.name.table)
    })
}

pub(crate) fn claim(declaration: &IndexDeclaration, shape: ClaimShape, cost: u64, payload: Vec<u8>) -> AccessClaim {
    AccessClaim {
        kind: declaration.kind.clone(),
        declaration_name: declaration.name.clone(),
        declaration_generation: declaration.generation,
        shape,
        cost,
        payload,
    }
}

pub(crate) fn ordered_shape(sort: &SortExpr) -> ClaimShape {
    ClaimShape::Ordered {
        order_key: sort.expr.clone(),
        descending: sort.descending,
        nulls_first: sort.nulls_first,
    }
}

/// Whether an expression is the column of this name.
pub(crate) fn is_column(expr: &Expr, column: &str, context: &ClaimContext<'_>) -> bool {
    matches!(expr, Expr::Column { id, .. } if context.column_name(*id) == Some(column))
}

/// Every condition that a row must meet, from the first to the last, with each `AND` taken apart.
pub(crate) fn conjuncts(predicates: &[Expr]) -> impl Iterator<Item = &Expr> {
    let mut rest: Vec<&Expr> = predicates.iter().rev().collect();
    std::iter::from_fn(move || {
        let mut next = rest.pop()?;
        while let Expr::Binary { op: BinaryOp::And, left, right } = next {
            rest.push(right);
            next = left;
        }
        Some(next)
    })
}

pub(crate) fn fixed_operand<T>(expr: &Expr, literal: impl FnOnce(&Value) -> Option<T>) -> Option<Fixed<T>> {
    match expr {
        Expr::Literal(value) => literal(value).map(Fixed::Literal),
        Expr::Parameter { index, .. } => Some(Fixed::Parameter(ParameterIndex(*index))),
        _ => None,
    }
}

pub(crate) fn encode_fixed<T>(fixed: &Fixed<T>, out: &mut Vec<u8>, literal: impl FnOnce(&T, &mut Vec<u8>)) {
    match fixed {
        Fixed::Literal(value) => {
            out.push(step::fixed_tag(FixedForm::Literal));
            literal(value, out);
        }
        Fixed::Parameter(index) => {
            out.push(step::fixed_tag(FixedForm::Parameter));
            out.extend_from_slice(&step::parameter_word(index.0).to_be_bytes());
        }
    }
}

pub(crate) fn decode_fixed<T>(bytes: &mut &[u8], literal: impl FnOnce(&mut &[u8]) -> Result<T>) -> Result<Fixed<T>> {
    let [tag] = read_array::<1>(bytes)?;
    match step::fixed_form(tag).ok_or_else(invalid_claim)? {
        FixedForm::Literal => literal(bytes).map(Fixed::Literal),
        FixedForm::Parameter => {
            let word = u64::from_be_bytes(read_array(bytes)?);
            step::parameter_index(word).map(|index| Fixed::Parameter(ParameterIndex(index))).ok_or_else(invalid_claim)
        }
    }
}

pub(crate) fn read_array<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = bytes.split_first_chunk().ok_or_else(invalid_claim)?;
    *bytes = rest;
    Ok(*value)
}

pub(crate) fn write_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&step::length_word(bytes.len()).to_be_bytes());
    out.extend_from_slice(bytes);
}

pub(crate) fn read_bytes<'a>(bytes: &mut &'a [u8]) -> Result<&'a [u8]> {
    let word = u32::from_be_bytes(read_array(bytes)?);
    let len = step::run_length(word, bytes.len()).ok_or_else(invalid_claim)?;
    let (value, rest) = bytes.split_at(len);
    *bytes = rest;
    Ok(value)
}

pub(crate) fn read_text(bytes: &mut &[u8]) -> Result<String> {
    String::from_utf8(read_bytes(bytes)?.to_vec()).map_err(|_| invalid_claim())
}

pub(crate) fn invalid_claim() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_CLAIM, "Malformed SQL side-index claim payload")
}

pub(crate) fn check_cancellation(partition: &PartitionReadContext<'_>) -> Result<()> {
    if (partition.cancelled)() {
        return Err(Anomaly::from_code(crate::errors::CANCELLED, "SQL side-index read cancelled"));
    }
    Ok(())
}

pub(crate) async fn capture(
    partition: &PartitionReadContext<'_>, declaration: &IndexDeclaration, ordinal: usize, home_range: &KeyRange,
) -> Result<Box<dyn HeldSections>> {
    check_cancellation(partition)?;
    let held = partition.partition.sections(declaration, ordinal, home_range).await?;
    // Empty runs have no entry at which the reader could observe cancellation.
    check_cancellation(partition)?;
    Ok(held)
}

pub(crate) fn entries<'read, 'section>(
    read: &'read IndexRead<'section>, range: &KeyRange, bounds: TemporalBounds, now: i64,
) -> impl Iterator<Item = &'section SignedEntry> + use<'read, 'section> {
    read.entries_bitemporal(range, ScanDirection::Forward, bounds, now)
}

pub(crate) fn place_entries<'read, 'section, R>(
    read: &'read IndexRead<'section>,
    places: &'read [Vec<u8>],
    bounds: TemporalBounds,
    now: i64,
    ranges: impl Fn(&[u8]) -> R + 'read,
) -> impl Iterator<Item = &'section SignedEntry> + 'read
where
    R: IntoIterator<Item = KeyRange>,
    R::IntoIter: 'read,
{
    places.iter().flat_map(move |place| {
        ranges(place).into_iter().flat_map(move |range| entries(read, &range, bounds, now))
    })
}

/// The body of a signed SQL posting past its logical place and before its valid-time slice.
pub(crate) fn posting_key(entry: &SignedEntry) -> Result<&[u8]> {
    sliced_entry_key(&entry.key).and_then(split_ordered_component).map(|(_, key)| key)
        .ok_or_else(|| Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid SQL section key"))
}

pub(crate) struct Candidates {
    admission: Box<dyn ReadCharge>,
    iids: BTreeSet<Iid>,
}

impl Candidates {
    pub(crate) fn from_entries<'a>(
        entries: impl Iterator<Item = &'a SignedEntry>, admission: Box<dyn ReadCharge>, check: impl Fn() -> Result<()>,
    ) -> Result<IndexAnswer> {
        let mut candidates = Self::new(admission);
        for entry in entries {
            check()?;
            candidates.insert(Iid(entry.version.iid))?;
        }
        candidates.finish()
    }

    pub(crate) fn new(admission: Box<dyn ReadCharge>) -> Self {
        Self { admission, iids: BTreeSet::new() }
    }

    pub(crate) fn contains(&self, iid: Iid) -> bool { self.iids.contains(&iid) }

    pub(crate) fn insert(&mut self, iid: Iid) -> Result<()> {
        self.insert_if(iid, || Ok(true))
    }

    pub(crate) fn insert_if(&mut self, iid: Iid, matches: impl FnOnce() -> Result<bool>) -> Result<()> {
        if !self.contains(iid) && matches()? {
            self.admission.charge(64)?;
            self.iids.insert(iid);
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<IndexAnswer> {
        Ok(IndexAnswer::Candidates(CandidateIids::from_set(self.iids, self.admission.budget())?))
    }
}

pub(crate) struct OrderedCandidates {
    pub(crate) direction: Direction,
    pub(crate) admission: Box<dyn ReadCharge>,
    keys: BTreeMap<Iid, (OwnedOrderKey, u64)>,
}

impl OrderedCandidates {
    pub(crate) fn new(direction: Direction, admission: Box<dyn ReadCharge>) -> Self {
        Self { direction, admission, keys: BTreeMap::new() }
    }

    pub(crate) fn len(&self) -> usize { self.keys.len() }

    /// A row stands at the first of its keys, whatever their order here (Lean `IndexBounds.the_kept_key_is_least`).
    /// Only a new nomination supplies an additional distinct rank witness.
    pub(crate) fn insert(&mut self, iid: Iid, key: OwnedOrderKey, key_bytes: u64) -> Result<bool> {
        match self.keys.entry(iid) {
            Entry::Vacant(slot) => {
                self.admission.charge(step::nomination_bytes(step::row_bytes(size_of::<OrderedEntry>()), key_bytes))?;
                slot.insert((key, key_bytes));
                Ok(true)
            }
            Entry::Occupied(mut slot) => {
                let (prior, prior_bytes) = slot.get();
                if self.direction.compare_key(&key, prior).is_lt() {
                    self.admission.charge(step::growth(key_bytes, *prior_bytes))?;
                    self.admission.release(step::growth(*prior_bytes, key_bytes));
                    slot.insert((key, key_bytes));
                }
                Ok(false)
            }
        }
    }

    /// Every nominated row without a claim about its order. The scan reads all of them before it consults a bound.
    pub(crate) fn nominate(self) -> Result<IndexAnswer> {
        let Self { admission, keys, .. } = self;
        Ok(IndexAnswer::Candidates(CandidateIids::from_set(keys.into_keys().collect(), admission.budget())?))
    }

    pub(crate) fn finish(self) -> IndexAnswer {
        let Self { direction, admission, keys } = self;
        let mut ordered: Vec<_> = keys.into_iter().map(|(iid, (key, _))| OrderedEntry {
            iid, bound: OrderBound::new(key, Some(iid), direction),
        }).collect();
        ordered.sort_unstable_by(|a, b| direction.compare_row(a.bound.key(), a.iid, b.bound.key(), b.iid));
        let entries = ordered.into_iter().map(move |entry| { let _held = &admission; Ok(entry) });
        IndexAnswer::Ordered(Box::pin(futures::stream::iter(entries)))
    }
}
