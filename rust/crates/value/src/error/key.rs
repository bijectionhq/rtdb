//! What is known of a client's key when its request ends, and how a refusal says so.
//!
//! A client that sends a write again under one key asks for one outcome. While nobody compared the key with what the log
//! holds, an earlier send may stand, and a refusal that reads as "not applied" would have the client write twice. So whoever
//! ends a request with a refusal names the state of the key, and there is no default to fall back on.
//!
//! `verification/verus/writer_asked` mounts this file, and Cargo Verus checks it with the crate.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What is known of the key of a request that ends.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Key {
    /// The request has none.
    Absent,
    /// Nobody compared it with everything that the log holds under it, so an earlier send may stand.
    Uncompared,
    /// The writer compared it, and no earlier send was applied.
    Compared,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Key {
    /// What the writer's own refusal says of the key. `in_doubt` is its mark that an earlier send may stand.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures (out is Uncompared) == in_doubt, (out is Compared) == !in_doubt,
    ))]
    pub fn after(in_doubt: bool) -> Self {
        if in_doubt { Key::Uncompared } else { Key::Compared }
    }

    /// The refusal that ends a request, as its caller hears it: `open` marks it where nobody compared the key.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(open, (error,)),
        ensures
            self is Uncompared ==> call_ensures(open, (error,), out),
            !(self is Uncompared) ==> out == error,
    ))]
    pub fn left<E>(self, error: E, open: impl FnOnce(E) -> E) -> E {
        match self {
            Key::Uncompared => open(error),
            Key::Absent | Key::Compared => error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Key;
    use crate::error::{Anomaly, BusyKind, Code, Kind, OutcomeEffect};

    fn busy() -> Anomaly { Anomaly::from_code(Code::new("test/busy", Kind::Busy(BusyKind::Busy)), "busy") }

    #[test]
    fn only_an_uncompared_key_puts_a_refusal_in_doubt() {
        assert_eq!(busy().with_key(Key::Absent), busy());
        assert_eq!(busy().with_key(Key::Compared), busy());
        let open = busy().with_key(Key::Uncompared);
        assert_eq!((open.code.clone(), open.effect()), (busy().code, OutcomeEffect::MayHaveApplied));
        assert_eq!(open.clone().with_key(Key::Compared), open, "no later word takes the doubt away");
    }

    #[test]
    fn a_refusal_in_the_place_of_another_keeps_its_doubt() {
        assert_eq!(busy().in_place_of(&busy()), busy());
        assert_eq!(busy().in_place_of(&busy().with_key(Key::Uncompared)), busy().with_key(Key::Uncompared));
    }
}
