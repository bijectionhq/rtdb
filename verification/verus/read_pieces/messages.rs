//! What `read_pieces` names of the crate `rtdb-typed`: the refusals of the judge and the names of the pieces.
//! Nothing here has a rule of its own.

pub mod erase {
    pub mod binding {
        pub struct BindingRef { pub place: Vec<u8> }
        #[derive(Clone, Copy)]
        pub enum BindingEvidence { Vacant { point: u64 }, Live { point: u64, unit: u64 }, Freezing, Closed }
    }
}

pub mod submit {
    use std::collections::BTreeSet;

    use super::erase::binding::BindingRef;
    use crate::line::Version;

    pub struct Key { pub bytes: Vec<u8> }
    pub struct UniqueRead { pub prefix: Vec<u8> }
    pub struct ScopedHolderRead { pub key: Vec<u8> }

    #[derive(Clone, Copy)]
    pub enum ChangeError { Retired { floor: Version }, Unavailable }
    #[derive(Clone, Copy)]
    pub enum IndexedGuardError { InvalidPredicate, History(ChangeError) }

    pub enum Refusal {
        KeyConflict,
        BindingUnread { binding: BindingRef, carrier: Key },
        UniqueUnread(BTreeSet<UniqueRead>),
        ScopedHoldersUnread(BTreeSet<ScopedHolderRead>),
        HoldDestinationsUnread(BTreeSet<Vec<u8>>),
        EvidenceUnavailable,
    }
}
