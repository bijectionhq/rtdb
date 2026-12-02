use crate::ready::{Readiness, readiness};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JournalRegressed {
    pub requested: u64,
    pub head: u64,
}

pub fn admit_fresh_token(requested: u64, confirmed_head: u64) -> Result<(), JournalRegressed> {
    match readiness(requested, confirmed_head, true, None, requested, false) {
        Readiness::Regressed => Err(JournalRegressed {
            requested,
            head: confirmed_head,
        }),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_observed_head_behind_the_token_proves_regression() {
        assert_eq!(admit_fresh_token(5, 5), Ok(()));
        assert_eq!(admit_fresh_token(5, 6), Ok(()));
        assert_eq!(
            admit_fresh_token(5, 4),
            Err(JournalRegressed {
                requested: 5,
                head: 4
            })
        );
    }
}
