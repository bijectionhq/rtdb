#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Failure {
    pub oracle: String,
    pub operations: Vec<String>,
}

pub fn reduce_failure<Step, Error>(
    mut plan: Vec<Step>,
    first_failure: &Failure,
    mut replay: impl FnMut(&[Step]) -> Result<Option<Failure>, Error>,
) -> Result<Vec<Step>, Error> {
    loop {
        let previous_len = plan.len();
        let mut index = 0;
        while index < plan.len() {
            let step = plan.remove(index);
            let outcome = replay(&plan)?;
            if outcome.as_ref() != Some(first_failure) {
                plan.insert(index, step);
                index += 1;
            }
        }
        if plan.len() == previous_len {
            return Ok(plan);
        }
    }
}
