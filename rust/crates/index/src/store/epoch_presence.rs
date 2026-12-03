use ::store::{derive::{Derive, DeriveMode, EntryKind, Manifest}, layout::{self, Family, Place}};
use rtdb_types::{Anomaly, Result};

use crate::visibility::written_basis;
use super::{DeriveWorkBudget, StoreView, closure_fence::epoch_presence_owner_key,
    epoch_claim::{epoch_close, matches_carrier, ordered_epoch}, value_of};

pub type EpochOwner = [u8; 88];
type Write = (Vec<u8>, Option<Vec<u8>>);

pub(super) fn publication(manifest_key: &[u8], owner: &EpochOwner) -> Write {
    (epoch_presence_owner_key(manifest_key), Some(owner.to_vec()))
}

pub(super) fn prior_owner(
    view: &StoreView<'_>, work: &mut DeriveWorkBudget, manifest: &[u8], key: &[u8],
) -> Result<Option<EpochOwner>> {
    let control = epoch_presence_owner_key(key);
    let Some(owner) = view.row(&control)? else {
        return Ok(None);
    };
    let value = value_of(owner)?;
    work.record_entry(&control, value.len())?;
    let input: EpochOwner = value.try_into().map_err(|_| invalid())?;
    let Some(original) = view.row(key)?.and_then(written_basis) else {
        return Err(invalid());
    };
    let stamp_version = key.strip_prefix(manifest).and_then(|order| order.get(8..16)).ok_or_else(invalid)?;
    if written_basis(owner) != Some(original) || original.incarnation() != view.cut().basis.incarnation()
        || stamp_version != original.position().to_be_bytes() || !matches_carrier(&input, manifest)
    {
        return Err(invalid());
    }
    Ok(Some(input))
}

fn presence_path(owner: &EpochOwner, identity: &[u8]) -> bool {
    let place = Place { partition: owner[..16].try_into().expect("fixed partition"), world: [0; 16] };
    let prefix = layout::stored(place, Family::Store as u8, b"owned.presence-delta\x00\x01");
    let Some(tail) = identity.strip_prefix(prefix.as_slice()) else { return false; };
    let Some(end) = ::store::derive::segment_end(tail, 0) else { return false; };
    let Some(name) = end.checked_sub(2).and_then(|end| std::str::from_utf8(&tail[..end]).ok()) else { return false; };
    !name.is_empty() && !name.as_bytes().contains(&0) && ::store::keys::relation_id(name) == owner[32..48]
        && tail.len() > end + 2 && ::store::derive::segment_end(tail, end) == Some(tail.len())
}

/// Choose which predecessor contributes to the new line. The decision
/// never opens a fact event and does not change the stored signed units.
pub(super) fn prepare(
    view: &StoreView<'_>, work: &mut DeriveWorkBudget, derive: &Derive,
    prior: Option<&[u8]>, previous: &mut Manifest, incoming: &EpochOwner,
) -> Result<()> {
    let manifest = derive.manifest_prefix.as_slice();
    let input = incoming;
    // A pending Original close withholds both hit and miss at this place.
    view.require_closure_ready_for_key(manifest)?;
    if !matches!(derive.levels.as_slice(), [level] if level.prefix == manifest && level.through.is_none())
        || !matches!(derive.mode, DeriveMode::Replace { .. }) || !matches_carrier(input, manifest)
        || ordered_epoch(view, work, input)? != epoch(input)
    {
        return Err(invalid());
    }
    let previous_owner = prior.map(|key| prior_owner(view, work, manifest, key)).transpose()?.flatten();
    let Some(predecessor) = previous_owner else {
        return if previous.segments.iter().any(|segment| presence_path(input, &segment.identity)) {
            Err(invalid())
        } else {
            Ok(())
        };
    };
    let same_address = predecessor[..80] == input[..80];
    let earlier = epoch(&predecessor);
    let next = epoch(input);
    let retired = same_address && earlier < next && settled(view, work, &predecessor)?;
    match prior_presence(same_address, earlier, next, retired) {
        PriorPresence::Keep => Ok(()),
        PriorPresence::Drop => {
            previous.segments.retain(|segment| {
                segment.kind != EntryKind::Boundary || !presence_path(&predecessor, &segment.identity)
            });
            Ok(())
        },
        PriorPresence::Refuse => Err(invalid()),
    }
}

pub(super) fn settled(view: &StoreView<'_>, work: &mut DeriveWorkBudget, owner: &EpochOwner) -> Result<bool> {
    let Some((stamp, ordinal)) = epoch_close(view, work, owner)? else { return Ok(false); };
    let partition = owner[..16].try_into().expect("fixed partition");
    view.has_exact_survivor_selection(stamp, ordinal, partition)
}

pub(super) fn retire_manifest(
    work: &mut DeriveWorkBudget, key: &[u8], manifest: &mut Manifest, epoch_writes: &mut Vec<Write>,
) -> Result<()> {
    // All contributions of this publication have already passed the exact
    // Original settlement. The ordinary purge can remove its content and
    // manifest without replaying the settled derivative removals.
    let control = epoch_presence_owner_key(key);
    work.record_entry(&control, 0)?;
    manifest.segments.clear();
    manifest.written_keys.clear();
    epoch_writes.push((control, None));
    Ok(())
}

pub(super) fn owns_manifest(view: &StoreView<'_>, key: &[u8]) -> Result<bool> {
    Ok(view.row(&epoch_presence_owner_key(key))?.is_some())
}

pub(super) fn refuse_maintenance() -> Anomaly {
    Anomaly::incorrect("rtdb.store/epoch-presence-maintenance", "Epoch-owned derivatives require their exact closure or publication")
}

fn epoch(input: &EpochOwner) -> u64 {
    u64::from_be_bytes(input[80..].try_into().expect("fixed epoch"))
}

fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb.store/epoch-presence-owner", "A presence line needs its exact live carrier epoch and authenticated predecessor")
}

mod admission;
use admission::{PriorPresence, prior_presence};
pub(super) fn permits_unenrolled_rewrite(owned: bool, derive: &Derive) -> bool {
    admission::permits_unenrolled_rewrite(owned, matches!(&derive.mode, DeriveMode::Backfill { writes } if writes.is_empty()))
}

pub(super) fn permits_owned_cleanup(purge: bool, exact_settlement: bool) -> bool {
    admission::permits_owned_cleanup(purge, exact_settlement)
}
