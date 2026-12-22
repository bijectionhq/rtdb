//! The permanent register of one physical name. The provider owns the
//! compare-and-swap. This module selects the state to install.

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum RecoveryTarget {
    Local,
    Bucket(String),
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Admission {
    Open { revision: u64, sends: u64, target: RecoveryTarget },
    Closed { target: RecoveryTarget },
    Settled,
}

#[derive(Clone, Copy)]
pub(super) enum Change<'a> { Admit, Send, Answer, Ship(&'a str) }

pub(super) enum Closing {
    AlreadyClosed,
    Pending,
    Compare(RecoveryTarget),
}

impl Admission {
    pub(super) fn initial() -> Self {
        Self::Open { revision: 0, sends: 0, target: RecoveryTarget::Local }
    }

    pub(super) fn pending(&self) -> bool {
        matches!(self, Self::Open { sends, .. } if *sends != 0)
    }

    pub(super) fn closing(self) -> Closing {
        match self {
            Self::Closed { .. } | Self::Settled => Closing::AlreadyClosed,
            Self::Open { sends: 0, target, .. } => Closing::Compare(target),
            Self::Open { .. } => Closing::Pending,
        }
    }

    pub(super) fn changed(self, change: Change<'_>) -> Option<Self> {
        let Self::Open { revision, sends, target } = self else { return None };
        let (sends, target) = match change {
            Change::Admit => (sends, target),
            Change::Send => (sends.checked_add(1)?, target),
            Change::Answer => (sends.checked_sub(1)?, target),
            Change::Ship(bucket) => match target {
                RecoveryTarget::Local => (sends, RecoveryTarget::Bucket(bucket.to_owned())),
                RecoveryTarget::Bucket(name) if name.as_str() == bucket => (sends, RecoveryTarget::Bucket(name)),
                RecoveryTarget::Bucket(_) => return None,
            },
        };
        Some(Self::Open { revision: revision.checked_add(1)?, sends, target })
    }
}
