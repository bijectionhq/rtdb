use rtdb_fold::{cursor::Cursor, kafka::TermPosition};
use rtdb_tenure::{
    port::{Epoch, Plan, Pos, Time},
    session::{self, Effect, Event, Phase, Session},
};

use rtdb_storage::reclaim::ledger::{InstalledEpoch, ReclamationLedger};
use rtdb_types::{
    Anomaly, Result, Term,
    kernel::{Header, Incarnation},
};

use crate::PartitionLogs;

use super::{
    kafka_fold::{AppliedDelivery, DurableWrite, KafkaReplayAnchor},
    replay_frame::WriteStamp,
};

pub(super) struct KafkaWriter<A>(Session<A>);

impl<A> KafkaWriter<A> {
    pub(super) fn follower(anchor: KafkaReplayAnchor, stamp: Option<Time>) -> Self {
        Self(Session::follower(epoch(anchor), anchor.effective, stamp))
    }

    pub(super) fn installed_writer(&self, anchor: KafkaReplayAnchor) -> Option<Epoch> {
        self.0.installed_writer().filter(|installed| {
            *installed == epoch(anchor) && matches!(anchor.sequence, TermPosition::Expecting(_))
        })
    }

    pub(super) fn plan(self, plan: Plan<A>) -> (Self, Vec<Effect<A>>) {
        self.dispatch(Event::Plan(plan))
    }

    pub(super) fn confirm_claim(
        self,
        installed: &AppliedDelivery,
        expected: DurableWrite,
    ) -> (Self, Vec<Effect<A>>) {
        let WriteStamp::Claim { term, .. } = expected.stamp else {
            return (self, Vec::new());
        };
        let Some(cover) = installed.confirm(expected) else {
            return (self, Vec::new());
        };
        if term != installed.at.term {
            return (self, Vec::new());
        }
        let (writer, mut effects) = self.dispatch(Event::Applied {
            through: cover,
            stamp: installed.stamp,
        });
        let (writer, claimed) = writer.dispatch(Event::Claimed {
            epoch: epoch(installed.at),
            cover,
        });
        effects.extend(claimed);
        (writer, effects)
    }

    pub(super) fn finish_ledger_install(
        self,
        installed: EpochInstall,
        anchor: KafkaReplayAnchor,
    ) -> (Self, Vec<Effect<A>>, Option<InstalledEpoch>) {
        let requested = match &installed {
            EpochInstall::Committed { requested, .. } | EpochInstall::Refused { requested, .. } => {
                *requested
            }
        };
        if !matches!(self.0.phase(), Phase::Install { epoch, .. } if epoch == requested) {
            return (self, Vec::new(), None);
        }
        if epoch(anchor) != requested || !matches!(anchor.sequence, TermPosition::Expecting(_)) {
            let (writer, effects) = self.dispatch(Event::LedgerInstallFailed {
                epoch: requested,
                current: Some(epoch(anchor)),
            });
            return (writer, effects, None);
        }
        match installed {
            EpochInstall::Committed { authority, .. }
                if authority.database() == anchor.incarnation()
                    && authority.epoch() == requested.0 =>
            {
                let (writer, effects) = self.dispatch(Event::LedgerInstalled { epoch: requested });
                (writer, effects, Some(authority))
            }
            EpochInstall::Refused { current, .. } => {
                let (writer, effects) = self.dispatch(Event::LedgerInstallFailed {
                    epoch: requested,
                    current,
                });
                (writer, effects, None)
            }
            EpochInstall::Committed { .. } => {
                let (writer, effects) = self.dispatch(Event::LedgerInstallFailed {
                    epoch: requested,
                    current: None,
                });
                (writer, effects, None)
            }
        }
    }

    fn dispatch(self, event: Event<A>) -> (Self, Vec<Effect<A>>) {
        let (session, effects) = session::step(self.0, event);
        (Self(session), effects)
    }
}

pub(super) enum EpochInstall {
    Committed {
        requested: Epoch,
        authority: InstalledEpoch,
    },
    Refused {
        requested: Epoch,
        current: Option<Epoch>,
    },
}

pub(super) async fn install_ledger_epoch(
    ledger: &ReclamationLedger,
    incarnation: Incarnation,
    requested: Epoch,
) -> EpochInstall {
    if ledger.database() != incarnation {
        return EpochInstall::Refused {
            requested,
            current: None,
        };
    }
    if let Ok(authority) = ledger.install(requested.0).await {
        return EpochInstall::Committed {
            requested,
            authority,
        };
    }
    let current = ledger
        .read()
        .await
        .ok()
        .and_then(|snapshot| snapshot.state().epoch())
        .map(Epoch);
    if current == Some(requested)
        && let Ok(authority) = ledger.install(requested.0).await
    {
        return EpochInstall::Committed {
            requested,
            authority,
        };
    }
    EpochInstall::Refused {
        requested,
        current: current.filter(|epoch| *epoch > requested),
    }
}

fn epoch(anchor: KafkaReplayAnchor) -> Epoch {
    Epoch(anchor.term.0.cast_unsigned())
}

pub(super) async fn append_claim(
    logs: &PartitionLogs,
    basis: &Cursor,
    epoch: Epoch,
    nonce: [u8; 16],
    now: Time,
) -> Result<DurableWrite> {
    let term = i64::try_from(epoch.0).map(Term).map_err(|_| {
        Anomaly::fault(
            "rtdb.replication/term-overflow",
            "Kafka leader term exhausted",
        )
    })?;
    let header = Header {
        prev: basis.chain(),
        replay_from: basis.replay_from().map(Pos),
    };
    let stored = logs.append_replica_claim(header, term, nonce, now).await?;
    let raw = Pos::from_zero_based_offset(stored.metadata.offset.0).ok_or_else(|| {
        Anomaly::fault(
            "rtdb/journal-regressed",
            "Kafka claim has no assigned position",
        )
    })?;
    Ok(DurableWrite {
        raw,
        stamp: WriteStamp::Claim { term, nonce },
        stored: stored.digest,
    })
}
