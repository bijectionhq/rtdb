//! A refused literal keeps its reason through advertisement checking.

use vstd::prelude::*;

verus! {

spec fn wrong_family(error: MemberAddressError) -> bool {
    error == MemberAddressError::Ipv4 || error == MemberAddressError::Ipv4Mapped
}

/// Both IPv4 representations stop before name resolution with a family error.
proof fn ipv4_stops_at_family(v6: Option<((), bool)>)
    requires v6 == None || v6 == Some(((), true)),
    ensures
        match family(v6) {
            Err(error) => wrong_family(error) && check(Err(error)) == Check::Refuse(error),
            Ok(()) => false,
        },
{
}

/// A native listener becomes a valid advertisement exactly when its socket identifies a peer.
proof fn native_advertisement(unspecified: bool, multicast: bool, port: u16, scope: u32)
    requires !(unspecified && multicast),
    ensures
        family(Some(((), false))) == Ok(()),
        check(if peer(unspecified, multicast, port, scope) { Ok(()) } else { Err(MemberAddressError::NotEndpoint) })
            == if !unspecified && !multicast && port != 0 && scope == 0 {
                Check::Accept
            } else {
                Check::Refuse(MemberAddressError::NotEndpoint)
            },
        !wrong_family(MemberAddressError::NotEndpoint),
{
}

proof fn only_parse_failure_resolves(error: MemberAddressError)
    ensures
        check(Err(error)) == Check::ResolveName <==> error == MemberAddressError::NotLiteral,
        wrong_family(error) ==> check(Err(error)) != Check::ResolveName,
{
}

}
