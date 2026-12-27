//! A refused literal keeps its reason through advertisement checking.

use crate::endpoint_step::{Advertisement, MemberAddressError, advertised, advertisement, listener, literal};
use vstd::prelude::*;

verus! {

spec fn wrong_family(error: MemberAddressError) -> bool {
    error == MemberAddressError::Ipv4 || error == MemberAddressError::Ipv4Mapped
}

/// Both IPv4 representations stop before name resolution with a family error.
fn ipv4_stops_at_family(v6: Option<((), bool)>)
    requires v6 == None || v6 == Some(((), true)),
{
    let address = listener(v6);
    let result = advertisement(address);
    assert(match address {
        Err(error) => wrong_family(error) && result == Advertisement::Refused(error),
        Ok(()) => false,
    });
}

/// A native listener becomes a valid advertisement exactly when its socket identifies a peer.
fn native_advertisement(unspecified: bool, multicast: bool, port: u16, scope: u32) {
    let native = listener(Some(((), false)));
    let endpoint = advertised((), unspecified, multicast, port, scope);
    let result = advertisement(endpoint);
    assert(native == Ok(()));
    assert(result == if !unspecified && !multicast && port != 0 && scope == 0 {
        Advertisement::Accepted
    } else {
        Advertisement::Refused(MemberAddressError::NotEndpoint)
    });
    assert(!wrong_family(MemberAddressError::NotEndpoint));
}

fn only_parse_failure_resolves(error: MemberAddressError) {
    let failed = literal::<(), ()>(Err(()));
    let fallback = advertisement(failed);
    let result = advertisement::<()>(Err(error));
    assert(fallback is CheckName);
    assert(result is CheckName <==> error is NotLiteral);
    assert(wrong_family(error) ==> result is Refused);
}

}
