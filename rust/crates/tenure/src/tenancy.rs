use crate::{port::Epoch, session_rules::accepts_committed};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Tenancy {
    #[default]
    Empty,
    Open {
        epoch: Epoch,
    },
    Released {
        epoch: Epoch,
    },
    Retired {
        epoch: Epoch,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriterKind<A> {
    Batch,
    Release { to: Option<A>, retire: bool },
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Regressed;

impl Regressed {
    pub const CODE: &'static str = "rtdb/journal-regressed";
}

pub fn admit_committed<A>(
    tenancy: Tenancy,
    epoch: Epoch,
    kind: &WriterKind<A>,
) -> Result<Tenancy, Regressed> {
    let admitted = match tenancy {
        Tenancy::Empty => true,
        Tenancy::Open { epoch: highest } => accepts_committed(false, false, highest.0, epoch.0),
        Tenancy::Released { epoch: previous } => {
            accepts_committed(false, true, previous.0, epoch.0)
        }
        Tenancy::Retired { epoch: retired } => accepts_committed(true, false, retired.0, epoch.0),
    };
    if !admitted {
        return Err(Regressed);
    }
    Ok(match kind {
        WriterKind::Release { retire: true, .. } => Tenancy::Retired { epoch },
        WriterKind::Release { retire: false, .. } => Tenancy::Released { epoch },
        WriterKind::Batch | WriterKind::Other => Tenancy::Open { epoch },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn released_epoch_is_closed_and_retirement_is_terminal() {
        let open = admit_committed(Tenancy::Empty, Epoch(2), &WriterKind::<()>::Batch).unwrap();
        assert_eq!(
            admit_committed(open, Epoch(1), &WriterKind::<()>::Batch),
            Err(Regressed)
        );
        let released = admit_committed(
            open,
            Epoch(2),
            &WriterKind::<()>::Release {
                to: None,
                retire: false,
            },
        )
        .unwrap();
        assert_eq!(
            admit_committed(released, Epoch(2), &WriterKind::<()>::Batch),
            Err(Regressed)
        );
        let retired = admit_committed(
            released,
            Epoch(3),
            &WriterKind::<()>::Release {
                to: None,
                retire: true,
            },
        )
        .unwrap();
        assert_eq!(
            admit_committed(retired, Epoch(4), &WriterKind::<()>::Other),
            Err(Regressed)
        );
    }
}
