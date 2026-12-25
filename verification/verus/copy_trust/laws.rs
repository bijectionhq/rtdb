//! A damaged copy never decides what a read answers, and no later read meets it.
//!
//! The premise is `sealed_place`: bytes that open at a place are the bytes that were sealed for it. So a copy that opens
//! says what the provider's object says.

use vstd::prelude::*;

use super::copy_trust::{FromCopy, believed};

verus! {

/// What a reader hears.
pub enum Answer<A> { Of(A), Refused }

/// One read: over the node's copy, if it has one, and over the provider if the copy is not believed.
pub open spec fn read<B, A>(
    copy: Option<B>, judged: spec_fn(B) -> FromCopy, says: spec_fn(B) -> A, provider: Answer<A>,
) -> (Answer<A>, Option<B>) {
    match copy {
        Some(bytes) => if !believed(judged(bytes)) { (provider, None) }
            else if judged(bytes) == FromCopy::Opened { (Answer::Of(says(bytes)), copy) }
            else { (Answer::Refused, copy) },
        None => (provider, None),
    }
}

/// Whatever a copy holds, a read hears what the provider would say or that the storage refused. It never hears that the
/// object is damaged or has no key because the copy is or has.
pub proof fn a_copy_is_never_the_last_word<B, A>(
    copy: Option<B>, judged: spec_fn(B) -> FromCopy, says: spec_fn(B) -> A, provider: Answer<A>,
)
    requires forall|bytes: B| #[trigger] judged(bytes) == FromCopy::Opened ==> Answer::Of(says(bytes)) == provider,
    ensures
        read(copy, judged, says, provider).0 == provider || read(copy, judged, says, provider).0 == Answer::<A>::Refused,
        copy.is_some() && (judged(copy.unwrap()) == FromCopy::Broken || judged(copy.unwrap()) == FromCopy::NoKey)
            ==> read(copy, judged, says, provider) == (provider, None::<B>),
{
}

}
