// What a writer learns of a descendant before it adopts a unit from it (`rtdb_typed_model` `erase::binding`).
use crate::{coord::Version, probe::{adopted, check_probe_batch, AdoptionBasis, AdoptionRefusal, BindingRef, DescendantBindingProbe}};
use vstd::prelude::*;

verus! {

/// A batch that was taken holds one settled answer for each question.
pub fn a_taken_batch_answers_every_question(asked: &[BindingRef], answers: &[DescendantBindingProbe], at: usize)
    requires at < asked@.len(),
{
    if check_probe_batch(asked, answers).is_ok() {
        assert(answers@.len() == asked@.len());
        assert(asked@[at as int].intent.names_unit() == asked@[at as int].intent.names_unit());
        assert(!(answers@[at as int] is Freezing));
        assert(answers@[at as int] matches DescendantBindingProbe::Live { unit, .. } ==> unit == asked@[at as int].intent.names_unit());
    }
}

/// One taken batch ends the questions: no answer in it leads to asking the same descendant again, and none parks the write.
pub fn a_descendant_is_asked_once(
    asked: &[BindingRef], answers: &[DescendantBindingProbe], at: usize, born: bool, through: Version,
    covers: impl Fn(&AdoptionBasis) -> bool,
)
    requires at < asked@.len(), forall|basis: &AdoptionBasis| #[trigger] call_requires(covers, (basis,)),
{
    if check_probe_batch(asked, answers).is_ok() {
        assert(asked@[at as int].intent.names_unit() == asked@[at as int].intent.names_unit());
        let out = adopted(asked[at].intent.unit(), born, through, Some(&answers[at]), covers);
        assert(!(out is Err && (out->Err_0 is ProbeRequired || out->Err_0 is Freezing)));
    }
}

/// A descendant that was not asked, and whose birth alone does not admit the unit, admits nothing.
pub fn an_unasked_descendant_admits_nothing(asked: &BindingRef, through: Version, covers: impl Fn(&AdoptionBasis) -> bool)
    requires forall|basis: &AdoptionBasis| #[trigger] call_requires(covers, (basis,)),
{
    let out = adopted(asked.intent.unit(), false, through, None, covers);
    assert(out is Err && out->Err_0 is ProbeRequired);
}

}
