use ::store::{derive::{Derive, DeriveMode, EntryKind, Manifest}, layout::{self, Family, Place}};
use rtdb_types::{Anomaly, EntityId, Result};
use sha2::{Digest, Sha256};

use super::{BranchView, DeriveWorkBudget, closure_fence::EPOCH_PRESENCE_OWNER,
    epoch_claim::{epoch_close, matches_carrier, ordered_epoch}, store_table, value_of};

pub type EpochOwner = [u8; 88];
type Write = (Vec<u8>, Option<Vec<u8>>);

pub(super) fn publication(manifest_key: &[u8], owner: &EpochOwner) -> Write {
    (owner_key(manifest_key), Some(owner.to_vec()))
}

fn owner_key(manifest_key: &[u8]) -> Vec<u8> {
    let digest: [u8; 32] = Sha256::digest(manifest_key).into();
    [EPOCH_PRESENCE_OWNER, &digest].concat()
}

fn prior_owner(
    view: &BranchView<'_>, work: &mut DeriveWorkBudget, manifest: &[u8], key: &[u8],
) -> Result<Option<EpochOwner>> {
    let control = owner_key(key);
    let at = view.cut().system_time;
    let table = store_table();
    let Some(owner) = view.row(&table, &EntityId::Binary(control.clone()), at) else {
        work.record_entry(&control, 0)?;
        return Ok(None);
    };
    let value = value_of(owner)?;
    work.record_entry(&control, value.len())?;
    let input: EpochOwner = value.try_into().map_err(|_| invalid())?;
    let Some(original) = view.row(&table, &EntityId::Binary(key.to_vec()), at).and_then(|row| row.written_basis()) else {
        return Err(invalid());
    };
    let stamp_version = key.strip_prefix(manifest).and_then(|order| order.get(8..16)).ok_or_else(invalid)?;
    if owner.written_basis() != Some(original) || original.incarnation() != view.cut().basis.incarnation()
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
    view: &BranchView<'_>, work: &mut DeriveWorkBudget, derive: &Derive,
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
    let mut retired = false;
    if same_address && earlier < next && let Some((stamp, ordinal)) = epoch_close(view, work, &predecessor)? {
        let partition = predecessor[..16].try_into().expect("fixed partition");
        retired = view.has_exact_survivor_selection(stamp, ordinal, partition)?;
    }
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

fn epoch(input: &EpochOwner) -> u64 {
    u64::from_be_bytes(input[80..].try_into().expect("fixed epoch"))
}

fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb.store/epoch-presence-owner", "A presence line needs its exact live carrier epoch and authenticated predecessor")
}

mod admission;
use admission::{PriorPresence, prior_presence};
