use std::collections::BTreeMap;

use ::store::{derive::{DeriveEntry, EntryKind, Manifest}, layout::{self, Family, Place}, segment};
use rtdb_types::{Anomaly, EntityId, Result};

use super::{BranchView, DeriveWorkBudget, closure_fence::{CLOSED, EPOCH, EPOCH_CLOSE_WINDOW}, store_table, value_of};

mod decision;
use decision::{PriorClaim, prior_claim};

const TAG: &[u8; 4] = b"BEC1";
type Input = [u8; 88];

pub fn has_epoch_claim_value(value: &[u8]) -> bool {
    value.get(8..).is_some_and(|tail| tail.starts_with(TAG))
}

pub fn epoch_claim_value(value: &[u8], delta: i64) -> Option<&[u8; 88]> {
    value.strip_prefix(&delta.to_be_bytes())?.strip_prefix(TAG)?.try_into().ok()
}

fn owner<'a>(enter: &'a [u8], leave: &[u8]) -> Result<Option<&'a Input>> {
    if !has_epoch_claim_value(enter) && !has_epoch_claim_value(leave) { return Ok(None); }
    let input = epoch_claim_value(enter, 1).ok_or_else(invalid)?;
    if epoch_claim_value(leave, -1) != Some(input) || input[16..32] != [0; 16] {
        return Err(invalid());
    }
    Ok(Some(input))
}

fn place(input: &Input) -> Place {
    Place { partition: input[..16].try_into().expect("fixed partition"), world: [0; 16] }
}

pub(super) fn matches_carrier(input: &Input, manifest: &[u8]) -> bool {
    let prefix = layout::stored(place(input), Family::Fact as u8, &segment::segment(&input[32..48]));
    manifest.strip_prefix(prefix.as_slice()).is_some_and(|tail| {
        ::store::derive::segment_end(tail, 0).is_some_and(|end| tail[end..] == [4])
    })
}

fn address_key(input: &Input, namespace: &[u8], with_epoch: bool) -> Vec<u8> {
    let mut key = layout::stored(place(input), Family::Store as u8, &segment::segment(namespace));
    key.extend_from_slice(&input[48..if with_epoch { 88 } else { 80 }]);
    key
}

pub(super) fn ordered_epoch(view: &BranchView<'_>, work: &mut DeriveWorkBudget, input: &Input) -> Result<u64> {
    let key = address_key(input, EPOCH, false);
    let value = view.store_value(&key)?;
    work.record_entry(&key, value.map_or(0, <[u8]>::len))?;
    value.map_or(Ok(0), |value| value.try_into().map(u64::from_be_bytes).map_err(|_| invalid()))
}

pub(super) fn epoch_closed(view: &BranchView<'_>, work: &mut DeriveWorkBudget, input: &Input) -> Result<bool> {
    Ok(epoch_close(view, work, input)?.is_some())
}

pub(super) fn epoch_close(view: &BranchView<'_>, work: &mut DeriveWorkBudget, input: &Input)
    -> Result<Option<(super::StoreStamp, u64)>>
{
    let table = store_table();
    let cut = view.cut();
    let mask_key = address_key(input, CLOSED, true);
    let Some(mask) = view.row(&table, &EntityId::Binary(mask_key.clone()), cut.system_time) else {
        work.record_entry(&mask_key, 0)?;
        return Ok(None);
    };
    let mask_value = value_of(mask)?;
    work.record_entry(&mask_key, mask_value.len())?;
    let written = mask.written_basis().ok_or_else(invalid)?;
    let stamp: &[u8; 16] = mask_value.try_into().map_err(|_| invalid())?;
    if written.incarnation() != cut.basis.incarnation() || written.position() == 0 || written > cut.basis
        || stamp[8..] != written.position().to_be_bytes()
    {
        return Err(invalid());
    }
    let window_key = address_key(input, EPOCH_CLOSE_WINDOW, true);
    let window = view.row(&table, &EntityId::Binary(window_key.clone()), cut.system_time).ok_or_else(invalid)?;
    let value: &[u8; 48] = value_of(window)?.try_into().map_err(|_| invalid())?;
    work.record_entry(&window_key, value.len())?;
    let ordinal = u64::from_be_bytes(value[16..24].try_into().expect("fixed close ordinal"));
    if window.written_basis() != Some(written) || value[..16] != stamp[..]
        || ordinal < 1 << 63 || value[24..40] != input[32..48]
    {
        return Err(invalid());
    }
    Ok(Some((super::StoreStamp { micros: ::store::derive::stamp_micros(stamp), version: written.position() }, ordinal)))
}

pub(super) fn prepare(
    view: &BranchView<'_>, work: &mut DeriveWorkBudget, manifest: &[u8], previous: &mut Manifest, entries: &[DeriveEntry],
) -> Result<()> {
    let mut incoming = None;
    let mut claim_count = 0;
    for entry in entries.iter().filter(|entry| entry.kind == EntryKind::Claim) {
        claim_count += 1;
        if let Some(input) = owner(&entry.enter_value, &entry.leave_value)? {
            if incoming.replace(input).is_some() || !matches_carrier(input, manifest)
                || ordered_epoch(view, work, input)? != u64::from_be_bytes(input[80..].try_into().expect("fixed epoch"))
            {
                return Err(invalid());
            }
        }
    }
    if incoming.is_some() && claim_count != 1 { return Err(invalid()); }

    let mut closed = BTreeMap::new();
    let mut live = Vec::with_capacity(previous.segments.len());
    for segment in std::mem::take(&mut previous.segments) {
        if segment.kind == EntryKind::Claim && let Some(input) = owner(&segment.enter_value, &segment.leave_value)? {
            if !matches_carrier(input, manifest) { return Err(invalid()); }
            let retired = match closed.get(input) {
                Some(&retired) => retired,
                None => {
                    let retired = epoch_closed(view, work, input)?;
                    closed.insert(*input, retired);
                    retired
                }
            };
            let ready = view.require_closure_ready_for_key(&segment.identity);
            match prior_claim(retired, ready.is_ok(), claim_count == 0 || incoming == Some(input)) {
                PriorClaim::Drop => continue,
                PriorClaim::Keep => {},
                PriorClaim::Pending => ready?,
                PriorClaim::WrongOwner => return Err(invalid()),
            }
        }
        live.push(segment);
    }
    previous.segments = live;
    Ok(())
}

fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb.store/epoch-claim-owner", "An address claim needs its exact live carrier epoch and original closure")
}
