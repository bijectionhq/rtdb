//! What a plan is told of an act that it asked for.
//!
//! An act changes something outside, so its answer has a case that a read's answer needs not have: nobody knows whether it
//! was carried out. The port hands that case to the plan like any other answer.

/// How one sending of an act ended. `T` is what a done act gave, `R` why it was refused, and `E` what the caller reports.
///
/// Each case speaks of this sending alone. An earlier one of the same act may have been carried out, also where this one
/// was refused, so only the plan can say what a case means for its run. A port that can't tell answers `Unknown`.
#[derive(Clone, Copy)]
pub enum Outcome<T, R, E> {
    Done(T),
    /// The receiver said no and did nothing. The same act gets the same answer until something else changes.
    Refused(R),
    /// It wasn't carried out and never will be. The receiver may say yes to the same act later.
    NotDone(E),
    /// It was sent, and nothing says whether it was carried out. It may still be.
    Unknown(E),
}
