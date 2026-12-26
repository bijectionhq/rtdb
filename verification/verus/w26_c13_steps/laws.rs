//! Composition laws for writer turns, keeper identity, spatial reservations and typed reads.

use vstd::prelude::*;

verus! {


proof fn one_certificate_cannot_name_two_homes(cert: Option<&[u8]>, first: Seq<u8>, second: Seq<u8>)
    requires keepers_step::in_scope(cert, first), keepers_step::in_scope(cert, second),
    ensures keepers_step::agrees(first, second),
{
}



proof fn only_a_selected_invalid_address_refuses(admitted: Option<bool>, place: usize, id: usize)
    ensures
        (expiry_step::decision(admitted, place, id) is Malformed
            <==> expiry_step::selected(admitted) && !expiry_step::addressable(place, id)),
        (expiry_step::decision(admitted, place, id) is Keep
            <==> expiry_step::selected(admitted) && expiry_step::addressable(place, id)),
{
}



}
