//! Session binding bytes after the UUID has been rendered by the caller.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    identity is None ==> out@ == "anon:"@,
    identity matches Some(id) ==> out@ == "auth:"@ + id@ + ":"@,
))]
pub(super) fn prefix(identity: Option<&str>) -> String {
    let mut text = String::new();
    match identity {
        None => {
            let tag = "anon:";
            text.push_str(tag);
            #[cfg(verus_keep_ghost)]
            proof! { assert(text@ =~= tag@); }
        }
        Some(id) => {
            text.push_str("auth:");
            #[cfg(verus_keep_ghost)]
            proof! { assert(text@ =~= "auth:"@); }
            text.push_str(id);
            text.push_str(":");
        }
    }
    text
}
