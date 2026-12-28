//! The same answer with other continuations and other derived witnesses.
use super::{Answer, RankedPage, ReadFootprint};

impl<D> ReadFootprint<D> {
    pub fn carry_derived<E>(self, derived: impl FnMut(D) -> E) -> ReadFootprint<E> {
        let Self {
            table, places, families, derived: witness, text_statistics_partition_limit, text_scores_may_be_sampled,
            count_contributor_digest, aggregate_contributor_digest,
        } = self;
        ReadFootprint {
            table, partition_in: places, partition_prefixes: families, derived: witness.map(derived), text_statistics_partition_limit, text_scores_may_be_sampled,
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

fn carry_footprints<D, E>(footprints: Vec<ReadFootprint<D>>, mut derived: impl FnMut(D) -> E) -> Vec<ReadFootprint<E>> {
    footprints.into_iter().map(|footprint| footprint.carry_derived(&mut derived)).collect()
}

fn carry_pages<R, D, E>(pages: Vec<RankedPage<R, D>>, mut derived: impl FnMut(D) -> E) -> Vec<RankedPage<R, E>> {
    pages.into_iter().map(|page| page.carry_derived(&mut derived)).collect()
}

// Rebuild the same variant, moving every field for which no conversion is supplied.
// Both patterns and constructors are exhaustive, including for the unchanged variants.
macro_rules! carry_answer {
    ($answer:expr, $( $tuple:ident($value:ident $(=> $mapped:expr)?) ),* ;
        $( $record:ident { $( $field:ident $(=> $converted:expr)? ),* $(,)? } ),* $(,)?) => {
        match $answer {
            $( Answer::$tuple($value) => Answer::$tuple(carry_answer!(@field $value $(=> $mapped)?)), )*
            $( Answer::$record { $($field),* } => Answer::$record {
                $( $field: carry_answer!(@field $field $(=> $converted)?), )*
            }, )*
        }
    };
    (@field $field:ident) => { $field };
    (@field $field:ident => $converted:expr) => { $converted };
}

impl<R, C, D> Answer<R, C, D> {
    /// `cursor` carries over each section continuation and `derived` each witness. The rows stay as they are.
    pub fn carry<C2, D2, E>(
        self, mut cursor: impl FnMut(C) -> Result<C2, E>, mut derived: impl FnMut(D) -> D2,
    ) -> Result<Answer<R, C2, D2>, E> {
        Ok(carry_answer!(self,
            Count(count), Groups(groups), Described(described), Ranked(page => page.carry_derived(derived));
            Rows { rows, resume },
            SectionRows { rows, resume => cursor(resume)? },
            SectionAggregate { fragment, resume => resume.map(cursor).transpose()? },
            Total { count, sums },
            Nearest { page => page.carry_derived(derived), served },
            Fused {
                page => page.carry_derived(&mut derived), served, truncated,
                footprints => carry_footprints(footprints, &mut derived),
            },
            Joined {
                left => left.carry_derived(&mut derived),
                right => carry_pages(right, &mut derived),
                right_def, resume,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn untracked_answers_move_their_fields_without_converting_anything() {
        let carry = |answer: Answer<u8, u8, u8>| answer.carry(|_| Err::<u64, _>("unexpected cursor"), u64::from);
        let rows = Answer::Rows { rows: vec![1, 2], resume: None };
        assert_eq!(carry(rows), Ok(Answer::Rows { rows: vec![1, 2], resume: None }));
        let total = Answer::Total { count: 2, sums: vec![-3, 5] };
        assert_eq!(carry(total), Ok(Answer::Total { count: 2, sums: vec![-3, 5] }));
    }

    #[test]
    fn a_continuation_that_cannot_be_carried_fails_the_answer() {
        let page = |resume| Answer::<u8, u8, ()>::SectionRows { rows: vec![1, 2], resume };
        let carry = |answer: Answer<u8, u8, ()>| answer.carry(|cursor| if cursor == 0 { Err("ended") } else { Ok(u64::from(cursor)) }, |()| ());
        assert_eq!(carry(page(3)), Ok(Answer::SectionRows { rows: vec![1, 2], resume: 3_u64 }));
        assert_eq!(carry(page(0)), Err("ended"));
        assert_eq!(carry(Answer::Count(5)), Ok(Answer::Count(5)));
    }
}
