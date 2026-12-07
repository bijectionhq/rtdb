use {rtdb_budget::kernel::{Batch, Entry, Framed, DatabaseId}, rtdb_value::coord::Version};

use {crate::{cursor::{Cursor, Decision, FrameIdentity}, intake::{IntakeDecision, Watermarks}}, rtdb_budget::kernel::Digest};

pub trait Machine: Sized {
    type Value;
    type Prepared;
    type Retry;
    type Invalid;

    fn prepare(&self, batch: &Batch<Self::Value>) -> Result<Self::Prepared, Self::Retry>;
    fn apply(self, at: Version, prepared: Self::Prepared) -> Result<Self, Self::Invalid>;
}

pub struct Folded<M> {
    pub(crate) cursor: Cursor,
    pub(crate) machine: M,
    pub(crate) intake: Watermarks,
}

impl<M> Folded<M> {
    pub fn start(database_id: DatabaseId, machine: M) -> Self {
        Self {
            cursor: Cursor::new(database_id),
            machine,
            intake: Watermarks::default(),
        }
    }

    pub fn cursor(&self) -> &Cursor {
        &self.cursor
    }

    pub fn machine(&self) -> &M {
        &self.machine
    }

    pub fn intake(&self) -> &Watermarks {
        &self.intake
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Batch,
    RootPublish,
    Catalog,
    Writer,
    Reclamation,
    Lineage,
}

pub fn kind<V>(entry: &Entry<V>) -> Kind {
    match entry {
        Entry::Batch(_) => Kind::Batch,
        Entry::RootPublish(_) => Kind::RootPublish,
        Entry::Publish(_) | Entry::Removed(_) => Kind::Catalog,
        Entry::Claim(_) | Entry::Release(_) => Kind::Writer,
        Entry::Hold(_) => Kind::Reclamation,
        Entry::Lineage(_) => Kind::Lineage,
    }
}

pub enum Delivery<V> {
    Admitted(Framed<V>),
    Inert { at: Version, stored: Digest },
}

impl<V> Delivery<V> {
    pub fn at(&self) -> Version {
        match self {
            Self::Admitted(frame) => frame.at,
            Self::Inert { at, .. } => *at,
        }
    }

    pub fn entry(&self) -> Option<&Entry<V>> {
        match self {
            Self::Admitted(frame) => Some(&frame.stored.entry),
            Self::Inert { .. } => None,
        }
    }

    pub(crate) fn decide(&self, cursor: &Cursor) -> Decision {
        let decision = match self {
            Self::Admitted(frame) => cursor.decide(Self::identity(frame)),
            Self::Inert { at, stored } => cursor.decide_inert(at.0, *stored),
        };
        if decision == Decision::Apply
            && let Some(Entry::RootPublish(root_publish)) = self.entry()
            && (root_publish.through.0 > cursor.cut()
                || cursor
                    .retained_chain(root_publish.through.0)
                    .is_some_and(|chain| chain != root_publish.chain))
        {
            return Decision::Regressed;
        }
        decision
    }

    pub(crate) fn advance(&self, cursor: &mut Cursor) {
        match self {
            Self::Admitted(frame) => cursor.advance(
                Self::identity(frame),
                kind(&frame.stored.entry) == Kind::RootPublish,
            ),
            Self::Inert { at, stored } => cursor.advance_inert(at.0, *stored),
        }
    }

    fn identity(frame: &Framed<V>) -> FrameIdentity {
        FrameIdentity {
            at: frame.at.0,
            prev: frame.header.prev,
            replay_from: frame.header.replay_from.map(|at| at.0),
            stored: frame.stored.digest,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stepped {
    AppliedBatch,
    AppliedControl,
    SkippedIntake,
    Duplicate,
}

pub enum StepError<M: Machine> {
    Gap { cut: u64, at: u64 },
    Regressed,
    Retry { state: Box<Folded<M>>, cause: M::Retry },
    Invalid(M::Invalid),
}

pub fn step<M: Machine>(
    mut state: Folded<M>,
    frame: &Delivery<M::Value>,
) -> Result<(Folded<M>, Stepped), StepError<M>> {
    match frame.decide(&state.cursor) {
        Decision::Apply => {}
        Decision::Skip => return Ok((state, Stepped::Duplicate)),
        Decision::Gap => {
            return Err(StepError::Gap {
                cut: state.cursor.cut(),
                at: frame.at().0,
            });
        }
        Decision::Regressed => return Err(StepError::Regressed),
    }

    let Some(Entry::Batch(batch)) = frame.entry() else {
        frame.advance(&mut state.cursor);
        return Ok((state, Stepped::AppliedControl));
    };

    if let Some(intake) = &batch.intake
        && state.intake.admit(&intake.src, &intake.coord) == IntakeDecision::Skip
    {
        frame.advance(&mut state.cursor);
        return Ok((state, Stepped::SkippedIntake));
    }

    let prepared = match state.machine.prepare(batch) {
        Ok(prepared) => prepared,
        Err(cause) => return Err(StepError::Retry { state: Box::new(state), cause }),
    };
    state.machine = state
        .machine
        .apply(frame.at(), prepared)
        .map_err(StepError::Invalid)?;
    if let Some(intake) = &batch.intake {
        state.intake.advance(intake.src.clone(), intake.coord);
    }
    frame.advance(&mut state.cursor);
    Ok((state, Stepped::AppliedBatch))
}

#[cfg(test)]
mod tests {
    use {rtdb_value::timestamp::Timestamp, rtdb_budget::kernel::{Coord, Header, Intake, Src, StoredEntry}};

    use super::*;
    use crate::{digest::stored_frame_digest, intake::ResumePoint};

    #[derive(Debug, Default)]
    struct Resolved {
        applied: Vec<Version>,
        temporarily_unreadable: bool,
    }

    impl Machine for Resolved {
        type Value = ();
        type Prepared = ();
        type Retry = ();
        type Invalid = ();

        fn prepare(&self, _: &Batch<Self::Value>) -> Result<Self::Prepared, Self::Retry> {
            if self.temporarily_unreadable {
                Err(())
            } else {
                Ok(())
            }
        }

        fn apply(mut self, at: Version, _: Self::Prepared) -> Result<Self, Self::Invalid> {
            self.applied.push(at);
            Ok(self)
        }
    }

    fn delivery(state: &Folded<Resolved>, intake: Option<Intake>) -> Delivery<()> {
        let cursor = state.cursor();
        let at = cursor.cut() + 1;
        Delivery::Admitted(Framed {
            at: Version(at),
            header: Header {
                prev: cursor.chain(),
                replay_from: cursor.replay_from().map(Version),
            },
            stored: StoredEntry {
                entry: Entry::Batch(Batch {
                    t: Timestamp(at as i64),
                    ops: vec![],
                    key: None,
                    intake,
                }),
                digest: stored_frame_digest(&at.to_be_bytes()),
            },
        })
    }

    #[test]
    fn step_applies_one_source_resolution_across_duplicate_delivery_and_duplicate_intake() {
        let start = Folded::start(DatabaseId([1; 32]), Resolved::default());
        let coordinate = Coord {
            t: Timestamp(10),
            ord: 2,
        };
        let intake = Intake {
            src: Src::Source,
            coord: coordinate,
        };
        let first = delivery(&start, Some(intake.clone()));
        let (applied, kind) = step(start, &first).ok().unwrap();
        assert_eq!(kind, Stepped::AppliedBatch);
        let (applied, kind) = step(applied, &first).ok().unwrap();
        assert_eq!(kind, Stepped::Duplicate);

        let retry = delivery(&applied, Some(intake));
        let (applied, kind) = step(applied, &retry).ok().unwrap();
        assert_eq!(kind, Stepped::SkippedIntake);
        assert_eq!(applied.cursor().cut(), 2);
        assert_eq!(applied.machine().applied, [Version(1)]);
        assert_eq!(applied.intake().hw(&Src::Source), Some(&coordinate));
        assert_eq!(
            applied.intake().resume_point(&Src::Source),
            ResumePoint::At(Coord {
                ord: 3,
                ..coordinate
            }),
        );
    }

    #[test]
    fn retryable_prepare_leaves_the_cut_and_watermark_at_the_prior_prefix() {
        let start = Folded::start(
            DatabaseId([1; 32]),
            Resolved {
                temporarily_unreadable: true,
                ..Resolved::default()
            },
        );
        let intake = Intake {
            src: Src::Source,
            coord: Coord {
                t: Timestamp(10),
                ord: 0,
            },
        };
        let incoming = delivery(&start, Some(intake));
        let Err(StepError::Retry { state, cause: () }) = step(start, &incoming) else {
            panic!("temporarily unavailable data must leave a retryable state");
        };
        assert_eq!(state.cursor().cut(), 0);
        assert!(state.machine().applied.is_empty());
        assert_eq!(state.intake().hw(&Src::Source), None);
    }
    #[test]
    fn publication_cannot_bind_a_future_or_rewritten_cut() {
        use rtdb_budget::kernel::RootPublish;

        let state = Folded::start(DatabaseId([1; 32]), Resolved::default());
        let root_publish = |through, chain| {
            Delivery::Admitted(Framed {
                at: Version(1),
                header: Header {
                    prev: state.cursor().chain(),
                    replay_from: None,
                },
                stored: StoredEntry {
                    entry: Entry::<()>::RootPublish(RootPublish {
                        frontier: rtdb_value::coord::Version(through),
                        through: rtdb_value::coord::Lsn(through),
                        root: [2; 32],
                        codec: 4,
                        chain,
                        fold: [3; 32],
                        t_through: rtdb_value::timestamp::Timestamp(0),
                        reader_lease_floor: rtdb_value::timestamp::Timestamp::MIN,
                        writer_history_floor: 0,
                    }),
                    digest: stored_frame_digest(b"publish"),
                },
            })
        };
        assert_eq!(
            root_publish(0, state.cursor().chain()).decide(state.cursor()),
            Decision::Apply
        );
        assert_eq!(
            root_publish(1, state.cursor().chain()).decide(state.cursor()),
            Decision::Regressed
        );
        assert_eq!(
            root_publish(0, [9; 32]).decide(state.cursor()),
            Decision::Regressed
        );
    }
}
