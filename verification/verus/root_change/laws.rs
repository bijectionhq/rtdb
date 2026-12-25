use vstd::prelude::*;

use crate::root_change::{Activation, Asked, Edit, Standing, Under, activation, may_edit, may_sign_next, rotation_under};

verus! {

/// Once a rotation is published at the set's next version, nothing that names the version it ended is judged under the rule
/// that stands, and nothing else than that same rotation is judged under the rule that it ended.
fn a_rule_that_was_replaced_signs_no_further_change(old: Standing, set: u64, next: u64, later: Asked)
    requires old.version <= set, next == set + 1, later.from == old.version,
{
    let under = rotation_under(Standing { version: next, before: Some(old.version) }, later);
    assert(!(under is Current));
    assert(under is Before ==> later.same_ceiling && later.same_rule);
}

/// The holders of the rule that stands can always replace it, whatever was before. So no rotation locks a root.
fn a_root_that_stands_can_be_rotated(standing: Standing) {
    let under = rotation_under(standing, Asked { from: standing.version, same_ceiling: true, same_rule: false });
    assert(under is Current);
}

/// The rotation that was published is recognised when it is asked for again, so an answer that got lost changes nothing.
fn a_rotation_told_twice_is_made_once(old: Standing, next: u64) {
    let under = rotation_under(Standing { version: next, before: Some(old.version) },
        Asked { from: old.version, same_ceiling: true, same_rule: true });
    assert(under is Before);
}

/// Of the three edits exactly one group fits a name: a new root, or a change of the one that stands.
fn a_name_is_registered_or_changed_never_both(stands: bool, valid: bool, wider: bool) {
    let registered = may_edit(stands, Edit::Register { valid });
    let widened = may_edit(stands, Edit::Widen { valid, wider });
    let removed = may_edit(stands, Edit::Remove);
    assert(!(registered && (widened || removed)));
}

/// While a signer is installed, the key that ends it is another key at a later version. The version that stands is no change.
fn the_key_that_follows_is_another(installed: u64, asked: u64, well_formed: bool, same_key: bool) {
    let taken = may_sign_next(Some(installed), asked, well_formed, same_key);
    assert(taken ==> asked > installed && !same_key && well_formed);
    let again = activation(Some(installed), installed);
    assert(again is Installed);
}

} // verus!
