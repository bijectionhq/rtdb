#![allow(unexpected_cfgs)]

//! The bytes of one contributor and their exact charge. The page budget
//! counts a row and the sender keeps it, through the same calls. A writer
//! learns only whether the count still fits, never which of the two it feeds.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) struct Frame {
    charge: u64,
    bytes: Vec<u8>,
    keep: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Frame {
    pub closed spec fn used(&self) -> u64 { self.charge }

    pub closed spec fn kept(&self) -> Option<Seq<u8>> {
        if self.keep { Some(self.bytes@) } else { None }
    }

    /// A kept frame is as long as its charge.
    pub closed spec fn exact(&self) -> bool {
        if self.keep { self.bytes@.len() == self.charge } else { self.bytes@.len() == 0 }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Frame {
    /// A frame that builds nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.exact(), out.used() == 0, out.kept() == None::<Seq<u8>>,
    ))]
    pub(super) fn counting() -> Self {
        Self { charge: 0, bytes: Vec::new(), keep: false }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.exact(), out.used() == 0, out.kept() == Some(Seq::<u8>::empty()),
    ))]
    pub(super) fn keeping() -> Self {
        let out = Self { charge: 0, bytes: Vec::new(), keep: true };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.bytes@ =~= Seq::<u8>::empty()); }
        out
    }

    /// Append one piece. A charge past the width of the counter refuses and changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).exact(),
        ensures
            final(self).exact(),
            out.is_some() == (old(self).used() + piece@.len() <= u64::MAX),
            final(self).used() == old(self).used() + if out.is_some() { piece@.len() as int } else { 0 },
            final(self).kept() == match old(self).kept() {
                Some(bytes) => Some(if out.is_some() { bytes + piece@ } else { bytes }),
                None => None,
            },
    ))]
    pub(super) fn put(&mut self, piece: &[u8]) -> Option<()> {
        let Some(charge) = self.charge.checked_add(piece.len() as u64) else { return None };
        self.charge = charge;
        if self.keep {
            self.bytes.extend_from_slice(piece);
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.bytes@ =~= old(self).bytes@ + piece@); }
        }
        Some(())
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.used()))]
    pub(super) fn charge(self) -> u64 {
        self.charge
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.exact(), self.kept() is Some,
        ensures out@.len() == self.used(), self.kept() == Some(out@),
    ))]
    pub(super) fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}
