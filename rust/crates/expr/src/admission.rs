use rtdb_budget::allocation::AllocationScope as EvaluationScope;
use rtdb_value::error::Result;

#[derive(Clone, Copy)]
pub(crate) struct Admission<'a>(&'a EvaluationScope);

impl<'a> Admission<'a> {
    pub(crate) fn scope(self) -> &'a EvaluationScope {
        self.0
    }

    pub(crate) fn reserve(self, bytes: usize) -> Result<()> {
        self.0.reserve(bytes)
    }
}

impl<'a> From<&'a EvaluationScope> for Admission<'a> {
    fn from(allocation: &'a EvaluationScope) -> Self { Self(allocation) }
}
