// What a caller may rely on once its requirement is met.
use crate::requirement_step::{judge, known_feature, Callee};
use vstd::prelude::*;

verus! {

/// A listener's grant can only narrow the features in this process's manifest.
fn listener_grants_exact_manifest_members(manifest: &[String], name: &str, offered: bool) {
    let known = known_feature(manifest, name);
    let out = judge(Callee::Data, known, Some(offered));
    assert(out <==> (offered && exists|i: int|
        0 <= i < manifest@.len() && (#[trigger] manifest@[i])@ == name@));
}

/// A feature that the release or the listener does not have is never met, whatever the service.
pub fn an_absent_feature_is_never_met(callee: Callee, known: bool, offered: Option<bool>)
    requires !known || offered == Some(false),
{
    let out = judge(callee, known, offered);
    assert(!out);
}

/// A Data listener that does not say whether it serves a feature never passes it.
pub fn a_data_listener_has_to_say_what_it_offers(known: bool) {
    let out = judge(Callee::Data, known, None);
    assert(!out);
}

}
