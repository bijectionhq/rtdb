//! What `witness_line` names of the crate `rtdb-typed-model` and `rtdb-typed-engine`: why a witness has no judgment. Nothing here has a rule of its own.

pub mod submit {
    use crate::coord::Version;

    pub enum WitnessError { Invalid, TooOld { answer_floor: Version }, EvidenceUnavailable }
}
