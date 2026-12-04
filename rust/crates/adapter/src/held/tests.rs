use rtdb_fold::{Folded, Machine, Stepped, digest::stored_frame_digest, step};
use rtdb_types::kernel::{Batch, Entry, Framed, Header, Pos, Release, StoredEntry};

use super::*;

const DATABASE: DatabaseId = DatabaseId([19; 16]);

struct ControlOnly;

impl Machine for ControlOnly {
    type Value = ();
    type Prepared = ();
    type Retry = ();
    type Invalid = ();

    fn prepare(&self, _: &Batch<()>) -> Result<Self::Prepared, Self::Retry> {
        Err(())
    }

    fn apply(self, _: Pos, _: ()) -> Result<Self, Self::Invalid> {
        Err(())
    }
}

fn cut(position: u64) -> proto::Cut {
    proto::Cut {
        database_id: DATABASE.to_wire(),
        position,
        time_micros: None,
    }
}

#[test]
fn adapter_held_read_cut_evidence_certifies_the_exact_control_frame() {
    use proto::read_cut_evidence::Anchor;

    let state = Folded::start(log_database_id(DATABASE.0), ControlOnly);
    let digest = stored_frame_digest(b"recorded Release frame");
    let record = Framed {
        at: Pos(1),
        header: Header {
            prev: state.cursor().chain(),
            replay_from: None,
        },
        stored: StoredEntry {
            entry: Entry::Release(Release {
                to: None,
                retire: false,
            }),
            digest,
        },
    };
    let delivery = Delivery::Admitted(record.clone());
    let Ok((state, Stepped::AppliedControl)) = step(state, &delivery) else {
        panic!("expected a confirmed Release position");
    };
    let cut = cut(1);
    let cursor = state.cursor();
    let evidence = held_cut_evidence(&cut, DATABASE, cursor, Some(&delivery)).unwrap();
    let Some(Anchor::Record(record_evidence)) = evidence.anchor else {
        panic!("expected a record anchor");
    };
    assert_eq!(record_evidence.frame_digest.as_ref(), digest);

    let mut substituted = record;
    substituted.stored.digest = stored_frame_digest(b"different frame at position 1");
    assert_eq!(
        held_cut_evidence(
            &cut,
            DATABASE,
            cursor,
            Some(&Delivery::Admitted(substituted))
        ),
        Err(HeldCutEvidenceError::LogRegressed)
    );
    assert_eq!(
        held_cut_evidence::<()>(&cut, DATABASE, cursor, None),
        Err(HeldCutEvidenceError::FrameUnavailable)
    );
}

#[test]
fn adapter_held_read_cut_evidence_requires_the_exact_database_and_position() {
    use proto::read_cut_evidence::Anchor;

    let mut cut = cut(0);
    let cursor = Cursor::new(log_database_id(DATABASE.0));
    assert!(matches!(
        held_cut_evidence::<()>(&cut, DATABASE, &cursor, None)
            .unwrap()
            .anchor,
        Some(Anchor::Genesis(_))
    ));
    cut.position = 1;
    assert!(held_cut_evidence::<()>(&cut, DATABASE, &cursor, None).is_err());
    cut.position = 0;
    cut.database_id = Bytes::from_static(&[20; 16]);
    assert!(held_cut_evidence::<()>(&cut, DATABASE, &cursor, None).is_err());
}

#[test]
fn adapter_held_read_cut_evidence_refuses_another_journal_at_the_same_position() {
    let state = Folded::start(log_database_id([20; 16]), ControlOnly);
    let delivery = Delivery::Inert {
        at: Pos(1),
        stored: stored_frame_digest(b"recorded inert record in another journal"),
    };
    let Ok((state, Stepped::AppliedControl)) = step(state, &delivery) else {
        panic!("expected a recorded inert position");
    };
    assert_eq!(
        held_cut_evidence(&cut(1), DATABASE, state.cursor(), Some(&delivery)),
        Err(HeldCutEvidenceError::WrongCut)
    );
}

#[test]
fn adapter_held_read_cut_evidence_checks_the_exact_inert_record_digest() {
    let stored = stored_frame_digest(b"recorded inert record");
    let state = Folded::start(log_database_id(DATABASE.0), ControlOnly);
    let delivery = Delivery::Inert { at: Pos(1), stored };
    let Ok((state, Stepped::AppliedControl)) = step(state, &delivery) else {
        panic!("expected a recorded inert position");
    };
    let cut = cut(1);
    let cursor = state.cursor();
    assert!(held_cut_evidence(&cut, DATABASE, cursor, Some(&delivery)).is_ok());
    let swapped = Delivery::<()>::Inert {
        at: Pos(1),
        stored: stored_frame_digest(b"different inert record"),
    };
    assert_eq!(
        held_cut_evidence(&cut, DATABASE, cursor, Some(&swapped)),
        Err(HeldCutEvidenceError::LogRegressed)
    );
}
