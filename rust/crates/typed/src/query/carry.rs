//! The same answer with other continuations and other derived witnesses.
use super::{Answer, RankedPage, ReadFootprint};

impl<D> ReadFootprint<D> {
    pub fn carry_derived<E>(self, derived: impl FnMut(D) -> E) -> ReadFootprint<E> {
        let Self {
            table, places, families, derived: witness, text_statistics_partition_limit, text_scores_may_be_sampled,
            count_contributor_digest, aggregate_contributor_digest,
        } = self;
        ReadFootprint {
            table, places, families, derived: witness.map(derived), text_statistics_partition_limit, text_scores_may_be_sampled,
            count_contributor_digest, aggregate_contributor_digest,
        }
    }
}

impl<R, D> RankedPage<R, D> {
    pub fn carry_derived<E>(self, derived: impl FnMut(D) -> E) -> RankedPage<R, E> {
        let Self { rows, resume, footprint, meta } = self;
        RankedPage { rows, resume, footprint: footprint.carry_derived(derived), meta }
    }
}

impl<R, C, D> Answer<R, C, D> {
    /// `cursor` carries over each section continuation and `derived` each witness. The rows stay as they are.
    pub fn carry<C2, D2, E>(
        self, mut cursor: impl FnMut(C) -> Result<C2, E>, mut derived: impl FnMut(D) -> D2,
    ) -> Result<Answer<R, C2, D2>, E> {
        Ok(match self {
            Self::Rows { rows, resume } => Answer::Rows { rows, resume },
            Self::SectionRows { rows, resume } => Answer::SectionRows { rows, resume: cursor(resume)? },
            Self::Count(count) => Answer::Count(count),
            Self::Groups(groups) => Answer::Groups(groups),
            Self::SectionAggregate { fragment, resume } => {
                Answer::SectionAggregate { fragment, resume: resume.map(cursor).transpose()? }
            }
            Self::Total { count, sums } => Answer::Total { count, sums },
            Self::Ranked(page) => Answer::Ranked(page.carry_derived(derived)),
            Self::Nearest { page, served } => Answer::Nearest { page: page.carry_derived(derived), served },
            Self::Fused { page, served, truncated, footprints } => Answer::Fused {
                page: page.carry_derived(&mut derived), served, truncated,
                footprints: footprints.into_iter().map(|footprint| footprint.carry_derived(&mut derived)).collect(),
            },
            Self::Joined { left, right, right_def, resume } => Answer::Joined {
                left: left.carry_derived(&mut derived), right: right.into_iter().map(|page| page.carry_derived(&mut derived)).collect(), right_def, resume,
            },
            Self::Described(described) => Answer::Described(described),
            Self::EmptyRange { first_occupied } => Answer::EmptyRange { first_occupied },
            Self::FirstExpiry(first) => Answer::FirstExpiry(first),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_continuation_that_cannot_be_carried_fails_the_answer() {
        let page = |resume| Answer::<u8, u8, ()>::SectionRows { rows: vec![1, 2], resume };
        let carry = |answer: Answer<u8, u8, ()>| answer.carry(|cursor| if cursor == 0 { Err("ended") } else { Ok(u64::from(cursor)) }, |()| ());
        assert_eq!(carry(page(3)), Ok(Answer::SectionRows { rows: vec![1, 2], resume: 3_u64 }));
        assert_eq!(carry(page(0)), Err("ended"));
        assert_eq!(carry(Answer::Count(5)), Ok(Answer::Count(5)));
    }
}
