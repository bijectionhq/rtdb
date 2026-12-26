// What a join and a grouping rely on where a key is absent.
use crate::purpose::KeyPurpose;
use crate::truth::absent_equality;
use vstd::prelude::*;

verus! {

/// The decoded comparison selected by the index accepts two missing keys exactly when the index pairs them.
fn decoded_comparison(purpose: KeyPurpose) -> (grouped: bool)
    ensures grouped == purpose.together(true, true, false),
{
    let nulls = purpose.nulls();
    proof { assert(crate::purpose::ties(nulls, true, true, false) == purpose.together(true, true, false)); }
    crate::purpose::groups_absent(nulls)
}

/// The comparison of two rows by one key, as every operator makes it: the absent key first, and then the values.
fn rows_meet_as_their_purpose_says(purpose: KeyPurpose, left_absent: bool, right_absent: bool, equal: bool) -> (met: bool)
    ensures met == purpose.together(left_absent, right_absent, equal),
{
    let nulls = purpose.nulls();
    proof { assert(crate::purpose::ties(nulls, left_absent, right_absent, equal) == purpose.together(left_absent, right_absent, equal)); }
    match absent_equality(nulls, left_absent, right_absent) {
        Some(Some(decided)) => decided,
        Some(None) => false,
        None => equal,
    }
}

/// No join pairs a row whose key is absent. A grouping puts each such row beside every other and beside no row with a key, so
/// it is in one group.
proof fn an_absent_key_pairs_with_nothing_and_has_one_group(other_absent: bool, equal: bool)
    ensures
        !KeyPurpose::Pair.together(true, other_absent, equal),
        !KeyPurpose::Pair.together(other_absent, true, equal),
        KeyPurpose::Group.together(true, other_absent, equal) == other_absent,
        KeyPurpose::Group.together(other_absent, true, equal) == other_absent,
{
}

}
