use rtdb_fold::kafka::TermPosition;
use rtdb_tenure::{
    port::{Epoch, Plan, Time},
    session::{self, Effect, Event, Session},
};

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

    fn dispatch(self, event: Event<A>) -> (Self, Vec<Effect<A>>) {
        let (session, effects) = session::step(self.0, event);
        (Self(session), effects)
    }
}

fn epoch(anchor: KafkaReplayAnchor) -> Epoch {
    Epoch(anchor.term.0.cast_unsigned())
}
