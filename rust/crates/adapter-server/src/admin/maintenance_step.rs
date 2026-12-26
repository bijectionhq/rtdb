//! What an order of maintenance names, and which one reports a flush.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn flushes(flush: Option<bool>) -> bool { flush == Some(true) }

}

/// Where a transfer leaves its database.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Transfer<N> {
    /// With the node that the order names.
    To(N),
    /// With no writer.
    Parked,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match successor { Some(node) => out == Transfer::To(node), None => out == Transfer::<N>::Parked },
))]
pub(super) fn transfer<N>(successor: Option<N>) -> Transfer<N> {
    match successor {
        Some(node) => Transfer::To(node),
        None => Transfer::Parked,
    }
}

/// The id of a database, byte for byte. Another length names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes@.len() == 16,
    out matches Some(id) ==> (forall|i: int| 0 <= i < 16 ==> #[trigger] id@[i] == bytes@[i]),
))]
pub(super) fn database_bytes(bytes: &[u8]) -> Option<[u8; 16]> {
    if bytes.len() != 16 {
        return None;
    }
    let mut id = [0u8; 16];
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bytes@.len() == 16,
            next <= 16,
            forall|i: int| 0 <= i < next ==> #[trigger] id@[i] == bytes@[i],
        decreases 16 - next,
    ))]
    while next < 16 {
        id[next] = bytes[next];
        next += 1;
    }
    Some(id)
}

/// Installation and operator requests must name a database, even when the field is present.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes@.len() == 16 && (exists|i: int| 0 <= i < 16 && #[trigger] bytes@[i] != 0),
    out matches Some(id) ==> id@ == bytes@,
))]
pub(crate) fn named_database(bytes: &[u8]) -> Option<[u8; 16]> {
    let Some(id) = database_bytes(bytes) else { return None; };
    #[cfg(verus_keep_ghost)]
    proof! { assert(id@ =~= bytes@); }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 16,
            bytes@.len() == 16,
            id@ == bytes@,
            forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] == 0,
        decreases 16 - at,
    ))]
    while at < 16 {
        if id[at] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[at as int] != 0); }
            return Some(id);
        }
        at += 1;
    }
    None
}

/// `flush` is what a flush answered, and absent where the order asked for none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> flushes(flush)))]
pub(super) fn reports_flush(flush: Option<bool>) -> bool {
    match flush {
        Some(flushed) => flushed,
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_database_id_has_sixteen_bytes() {
        let bytes: [u8; 17] = std::array::from_fn(|at| at as u8 + 1);
        assert_eq!(database_bytes(&bytes[..16]).as_ref().map(|id| id.as_slice()), Some(&bytes[..16]));
        for length in [0, 15, 17] { assert_eq!(database_bytes(&bytes[..length]), None, "{length}"); }
    }

    #[test]
    fn an_order_that_flushes_nothing_reports_no_flush() {
        assert!(reports_flush(Some(true)));
        assert!(!reports_flush(Some(false)));
        assert!(!reports_flush(None));
    }
}
