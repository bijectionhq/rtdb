// What a caller may rely on once its requirement is met.
use crate::requirement_step::{judge, known_feature, Asked, Callee, Verdict};
use vstd::prelude::*;

verus! {

/// A listener's grant can only narrow the features in this process's manifest.
fn listener_grants_exact_manifest_members(manifest: &[String], name: &str, offered: bool) {
    let known = known_feature(manifest, name);
    let out = judge(Callee::Data, Asked::Feature { known, offered: Some(offered) });
    assert((out is Met) <==> (offered && exists|i: int|
        0 <= i < manifest@.len() && (#[trigger] manifest@[i])@ == name@));
}

/// A feature that the release or the listener does not have is never met, whatever the service.
pub fn an_absent_feature_is_never_met(callee: Callee, known: bool, offered: Option<bool>)
    requires !known || offered == Some(false),
{
    let out = judge(callee, Asked::Feature { known, offered });
    assert(out is Unmet);
}

/// A Data listener that does not say whether it serves a feature never passes it.
pub fn a_data_listener_has_to_say_what_it_offers(known: bool) {
    let out = judge(Callee::Data, Asked::Feature { known, offered: None });
    assert(out is Unmet);
}

/// A build outside the named set never answers, and only a Data call is held to a set at all.
pub fn only_a_named_build_answers_a_data_call(callee: Callee, accepted: bool) {
    let out = judge(callee, Asked::Revision { accepted });
    assert(out is Met ==> accepted && callee is Data);
}

}
