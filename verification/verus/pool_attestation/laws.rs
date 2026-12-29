//! Laws about pool attestations, stated over the shipped steps.

use vstd::prelude::*;

use crate::{cbor::{Kind, begun_whole, one_head, one_part, one_whole}, evidence_step::{current, expiry, fields, form, last}};

verus! {

/// The signed bytes of an attestation name one activation, one deadline and one statement.
pub(crate) proof fn one_attestation(
    activation: u64, expires_at: i64, statement: Seq<u8>, activation2: u64, expires_at2: i64, statement2: Seq<u8>,
)
    requires
        form(activation, expires_at, statement) == form(activation2, expires_at2, statement2),
        statement.len() <= u64::MAX, statement2.len() <= u64::MAX,
    ensures activation == activation2, expires_at == expires_at2, statement == statement2,
{
    let none = Seq::<u8>::empty();
    one_head(Kind::List, 3, fields(activation, expires_at, statement), 3, fields(activation2, expires_at2, statement2));
    one_head(
        Kind::Unsigned, activation, begun_whole(expires_at, last(statement)),
        activation2, begun_whole(expires_at2, last(statement2)),
    );
    one_whole(expires_at, last(statement), expires_at2, last(statement2));
    one_part(Kind::Bytes, statement, none, statement2, none);
}

/// An attestation is accepted under its own activation alone, and for thirty seconds from when it was made.
pub(crate) fn an_attestation_lives_thirty_seconds(activation: u64, version: u64, made: i64, now: i64) {
    if let Some(expires_at) = expiry(made) {
        let accepted = current(activation, version, now, expires_at);
        assert(accepted <==> (activation == version && (now as int) < (made as int) + 30_000_000));
    }
}

} // verus!
