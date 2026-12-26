//! Consequences shared by the contracts of the production steps.

use crate::{disposal_step, fence_recovery_step, founder_authority_step, installer_step, peer_step, retirement_step};
use vstd::prelude::*;

verus! {

fn skipped_coverage_requires_a_selected_child_without_writes(
    recorded: u64, selected: u64, cap: u64, birth: Option<(bool, u64)>, terminal: bool, registered: bool,
) {
    if disposal_step::selected_end(terminal, recorded, selected) {
        if let Some(cut) = disposal_step::probe_root(cap, selected, birth) {
            let skip = disposal_step::unregistered_cut(cut, registered);
            assert(skip is Some ==> terminal && !registered && birth == Some((true, recorded)));
            assert(skip matches Some(at) ==> at == cap && at == recorded && at == selected);
        }
    }
}

proof fn release_needs_a_different_replacement(same: bool, elsewhere: bool)
    ensures
        installer_step::may_bind(true, same) ==> !same,
        installer_step::can_release(installer_step::Claim::Vouched, elsewhere)
            && installer_step::may_bind(true, same) ==> elsewhere && !same,
        !installer_step::can_release(installer_step::Claim::Returned, elsewhere),
{}

proof fn a_label_fits_as_a_host(len: usize)
    requires peer_step::label_size(len),
    ensures peer_step::host_size(len),
{}

proof fn a_page_covers_its_drain(read: u64, drain: u64)
    requires fence_recovery_step::covers(read, fence_recovery_step::minimum(Some(drain))),
    ensures
        read >= drain,
        fence_recovery_step::covers(read, fence_recovery_step::minimum(None)),
{}

proof fn retained_retry_stays_in_window(at: i64, earliest: i64, latest: i64)
    requires earliest <= latest,
    ensures
        earliest <= disposal_step::bounded(disposal_step::delayed(at, earliest), latest) <= latest,
        earliest <= at <= latest ==> disposal_step::bounded(disposal_step::delayed(at, earliest), latest) == at,
{}

proof fn newest_revision_is_current(count: usize)
    requires count > 0,
    ensures
        founder_authority_step::slot(count as u64, count) == founder_authority_step::current_slot(count),
        founder_authority_step::slot(count as u64, count) is Some,
{}

proof fn settled_rows_cannot_survive_both_filters(listed: bool, read: bool)
    requires listed || read,
    ensures !(retirement_step::outstanding(listed) && retirement_step::outstanding(read)),
{}

}
