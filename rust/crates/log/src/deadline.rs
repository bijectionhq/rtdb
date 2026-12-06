use logkeeper_contract::{Digest32, EndCause, Head, Lsn, Refusal, Versioned, WriteResult};

use crate::{DatabaseLog, head_annex::HeadAnnex};

pub mod row;

pub fn valid_role(role: &str) -> bool {
    (1..=64).contains(&role.len())
        && role.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RowDeadlineRoots {
    pub slots: Option<Digest32>,
    pub fired: Option<Digest32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowDeadlineHead {
    Open(RowDeadlineRoots),
    Frozen { through: Lsn, fired: Option<Digest32> },
    Gone,
}

impl RowDeadlineHead {
    pub fn from_head(head: &Versioned<Head>) -> Result<Self, Refusal> {
        let roots = HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?.row_deadlines;
        Ok(match &head.value {
            Head::End { end, cause: EndCause::Terminal { .. } | EndCause::Split { .. }, .. } =>
                Self::Frozen { through: *end, fired: roots.fired },
            Head::End { .. } => Self::Gone,
            Head::Hot { .. } | Head::Cold(_) => Self::Open(roots),
        })
    }
}

impl DatabaseLog {
    /// Commits already durable index roots. The exact head version fences publication against terminal seals.
    pub async fn compare_row_deadline_roots(
        &self, observed: Versioned<Head>, next: RowDeadlineRoots,
    ) -> WriteResult<Versioned<Head>> {
        self.check_head(&observed.value)?;
        if matches!(observed.value, Head::End { .. }) {
            return Err(Refusal::Ended { current: Box::new(observed) }.into());
        }
        let mut annex = HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)?;
        annex.row_deadlines = next;
        self.heads.set_annex(&self.db, observed.version, annex.encode()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadline_role_is_bounded_ascii() {
        assert!(valid_role("Refresh_9-next"));
        assert!(valid_role(&"a".repeat(64)));
        assert!(!valid_role(&"a".repeat(65)));
        for invalid in ["", "réfresh", "a/b", "a b"] {
            assert!(!valid_role(invalid));
        }
    }
}
