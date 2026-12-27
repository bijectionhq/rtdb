//! The optional TLS override preserves the entire admitted origin.

use crate::http_client_w47_step::{admitted, folded, same_host};
use vstd::prelude::*;

verus! {

proof fn override_preserves_nonletters(name: Seq<u8>, host: Seq<u8>, i: int)
    requires
        admitted(Some(name), host),
        0 <= i < name.len(),
        !(65 <= name[i] <= 90),
        !(97 <= name[i] <= 122),
    ensures
        i < host.len(),
        host[i] == name[i],
{
    assert(folded(name[i]) == folded(host[i]));
}

proof fn overrides_for_one_host_agree(first: Seq<u8>, second: Seq<u8>, host: Seq<u8>)
    requires
        admitted(Some(first), host),
        admitted(Some(second), host),
    ensures same_host(first, second),
{
    assert forall|i: int| 0 <= i < first.len() implies folded(#[trigger] first[i]) == folded(second[i]) by {
        assert(folded(first[i]) == folded(host[i]));
        assert(folded(second[i]) == folded(host[i]));
    }
}

}
