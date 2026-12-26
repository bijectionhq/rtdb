use vstd::prelude::*;

use crate::access_step::{AccessVerb, Reach, act, admitted, held, lifecycle_admitted, name_under, needed, orders};

verus! {

proof fn disjoint(a: u16, b: u16)
    requires
        a == 0x40 || a == 0x80 || a == 0x100 || a == 0x200 || a == 0x400 || a == 0x800 || a == 0x1000 || a == 0x2000 || a == 0x4000,
        b == 1 || b == 2 || b == 4 || b == 8
            || b == 0x40 || b == 0x80 || b == 0x100 || b == 0x200 || b == 0x400 || b == 0x800 || b == 0x1000 || b == 0x2000 || b == 0x4000,
    ensures
        a != b ==> a & b == 0,
{
    assert((a == 0x40 || a == 0x80 || a == 0x100 || a == 0x200 || a == 0x400 || a == 0x800 || a == 0x1000 || a == 0x2000 || a == 0x4000)
        && (b == 1 || b == 2 || b == 4 || b == 8
            || b == 0x40 || b == 0x80 || b == 0x100 || b == 0x200 || b == 0x400 || b == 0x800 || b == 0x1000 || b == 0x2000 || b == 0x4000)
        && a != b ==> a & b == 0) by (bit_vector);
}

/// Each act has a bit that admits no other verb at any coverage, so a chain signed for a Resume permits no Drop, no Create
/// and no Fork.
pub proof fn an_act_bit_admits_its_own_act_alone(reach: Reach, rights: u16, signed: AccessVerb, asked: AccessVerb)
    requires
        act(signed),
        lifecycle_admitted(reach, rights, needed(signed).0, asked),
    ensures
        asked == signed,
{
    disjoint(needed(signed).0, 8);
    disjoint(needed(signed).0, needed(asked).0);
    disjoint(needed(signed).0, needed(asked).1);
}

/// Read, Write, Shape, Recover, Erase and Export together admit no act.
pub proof fn no_other_right_admits_an_act(reach: Reach, rights: u16, bits: u16, verb: AccessVerb)
    requires
        act(verb),
        bits & 0x7fc0 == 0,
    ensures
        !lifecycle_admitted(reach, rights, bits, verb),
{
    assert(bits & 0x7fc0 == 0 ==> bits & 0x40 == 0 && bits & 0x80 == 0 && bits & 0x100 == 0 && bits & 0x200 == 0
        && bits & 0x400 == 0 && bits & 0x800 == 0 && bits & 0x1000 == 0 && bits & 0x2000 == 0 && bits & 0x4000 == 0) by (bit_vector);
}

/// Whatever bits it holds, a chain that covers the cell or key ranges orders no act on a database.
pub proof fn only_a_chain_over_one_database_orders_an_act(reach: Reach, rights: u16, bits: u16, verb: AccessVerb)
    requires
        act(verb),
        lifecycle_admitted(reach, rights, bits, verb),
    ensures
        reach is Database,
{
}

/// A writer, even of the whole database, needs a separate signed bit to request a floor change.
pub proof fn only_the_floor_bit_on_one_database_requests_retirement(reach: Reach, rights: u16, bits: u16)
    ensures
        lifecycle_admitted(reach, rights, bits, AccessVerb::RaiseFloor)
            == (reach is Database && orders(rights) && bits & 0x4000 != 0),
{
}

/// Whoever may do everything else, over whatever, decides about no loss. It takes the bit, over the one database.
pub proof fn only_its_own_bit_decides_about_a_loss(reach: Reach, rights: u16, bits: u16)
    ensures
        lifecycle_admitted(reach, rights, bits, AccessVerb::DecideLossHolds)
            == (reach is Database && orders(rights) && bits & 0x800 != 0),
{
}

/// The right to decide about a loss gives nothing else, not even the question how that loss stands.
pub proof fn the_right_to_decide_about_a_loss_gives_nothing_else(reach: Reach, rights: u16, verb: AccessVerb)
    requires
        !(verb is DecideLossHolds),
    ensures
        !admitted(0x800, verb),
        !lifecycle_admitted(reach, rights, 0x800, verb),
{
    disjoint(0x800, needed(verb).0);
    disjoint(0x800, needed(verb).1);
}

/// A chain over one database creates and forks it with Recover, and with no other bit. The bit of an act does neither.
/// The chain needs some right besides the retirement of pools.
pub proof fn a_chain_over_one_database_creates_and_forks_with_recover_alone(rights: u16, bits: u16)
    ensures
        lifecycle_admitted(Reach::Database, rights, bits, AccessVerb::Create) == (orders(rights) && bits & 8 != 0),
        lifecycle_admitted(Reach::Database, rights, bits, AccessVerb::Fork) == (orders(rights) && bits & 8 != 0),
{
}

/// A chain whose only right is to retire pools gets no lifecycle verb, whatever it covers and whatever its access holds.
pub proof fn the_right_to_retire_a_pool_orders_nothing_of_a_database(reach: Reach, bits: u16, verb: AccessVerb)
    ensures
        !lifecycle_admitted(reach, 0x40, bits, verb),
        !held(0x40, bits, verb),
{
    assert(0x40u16 & !0x40u16 == 0) by (bit_vector);
}

/// Any other right takes a chain out of that refusal, also beside the retirement of pools.
pub proof fn any_other_right_leaves_the_access_to_decide(rights: u16, other: u16)
    requires
        rights & other != 0,
        other & 0x40 == 0,
    ensures
        orders(rights),
{
    assert(rights & other != 0 && other & 0x40 == 0 ==> rights & !0x40u16 != 0) by (bit_vector);
}

/// Two chains over different databases never bind one name. Every database id is written with the same number of bytes.
pub proof fn two_owners_want_no_common_name(one: Seq<u8>, other: Seq<u8>, name: Seq<u8>)
    requires
        one.len() == other.len(),
        name_under(one, name),
        name_under(other, name),
    ensures
        one == other,
{
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(name[i] == one[i]);
        assert(name[i] == other[i]);
    }
    assert(one =~= other);
}

} // verus!
