//! The transitions of an [`ActorCore`] as a TLA+ module, taken from the running code.
//!
//! [`transitions`] steps the core from its first state through every state that a finite set of messages reaches, and
//! writes what each step did as one row. `verification/tla/ActorDrive.tla` is the loop of [`drive`](super::drive) over
//! such rows, so TLC checks the interleavings of the step that ships and of no second description of it.
//! [`exclusive_transitions`] and `ExclusiveDrive.tla` are the same for [`drive_exclusive`](super::drive_exclusive).

#![allow(unexpected_cfgs)]

#[path = "tla_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tla_step;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::{contract::ActorCore, exclusive::ExclusiveCore};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod posture_step {
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;
    use super::super::exclusive::Posture;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match posture {
        Posture::Resting => out == (None::<A>, false),
        Posture::Acting(act) => out == (Some(act), false),
        Posture::Ended => out == (None::<A>, true),
    }))]
    pub(super) fn exclusive_act<A>(posture: Posture<A>) -> (Option<A>, bool) {
        match posture {
            Posture::Resting => (None, false),
            Posture::Acting(act) => (Some(act), false),
            Posture::Ended => (None, true),
        }
    }
}

/// The TLA+ value of a state, a message or an effect.
///
/// Two states that some message is answered differently in MUST have different values, or their rows merge into a choice
/// that the code does not make.
pub trait Tla {
    fn tla(&self) -> String;
}

/// The set of `items`, in their order.
pub fn set<T: Tla>(items: impl IntoIterator<Item = T>) -> String {
    let items: Vec<_> = items.into_iter().map(|item| item.tla()).collect();
    format!("{{{}}}", items.join(", "))
}

impl Tla for str {
    fn tla(&self) -> String {
        assert!(self.bytes().all(tla_step::label_byte), "{self:?} needs no escape in TLA+");
        format!("\"{self}\"")
    }
}

impl<T: Tla + ?Sized> Tla for &T {
    fn tla(&self) -> String {
        (**self).tla()
    }
}

/// The module `name`: the first state `Start`, and in `Transitions` one row for each reachable state and each message.
///
/// The text depends on the arguments only. Panics once more than `limit` states are reached, because rows for a part of
/// the states would let a check pass that never sees the rest.
pub fn transitions<C, M, E>(name: &str, start: C, messages: &[M], limit: usize) -> String
where
    C: ActorCore<M, E> + Clone + Tla,
    M: Clone + Tla,
    E: Tla,
{
    let first = start.tla();
    let mut reached = BTreeSet::from([first.clone()]);
    let mut open = VecDeque::from([start]);
    let mut rows = BTreeSet::new();
    while let Some(state) = open.pop_front() {
        for message in messages {
            let (next, started) = state.clone().step(message.clone());
            let started: Vec<_> = started.iter().map(Tla::tla).collect();
            let to = next.tla();
            rows.insert(transition_row(&state, message, &to, &started));
            if let Some(next) = tla_step::newly_reached(reached.insert(to), next) {
                assert!(tla_step::within_limit(reached.len(), limit), "{name} reaches more than {limit} states");
                open.push_back(next);
            }
        }
    }
    transition_module(name, &first, rows)
}

fn transition_row(state: &impl Tla, message: &impl Tla, to: &str, started: &[String]) -> String {
    format!(
        "  [from |-> {}, message |-> {}, to |-> {to}, started |-> <<{}>>]",
        state.tla(), message.tla(), started.join(", "),
    )
}

fn transition_module(name: &str, first: &str, rows: BTreeSet<String>) -> String {
    let rows: Vec<_> = rows.into_iter().collect();
    format!(
        "---- MODULE {name} ----\n\\* Written from the running code by rtdb_effects::actor::tla.\n\
         Start == {first}\n\nTransitions == {{\n{}\n}}\n====\n",
        rows.join(",\n"),
    )
}

fn exclusive_inputs<'a, C>(
    state: &'a C, sources: &[C::Source], news: &'a [(C::Source, C::Message)], answers: &'a [C::Message],
) -> (Vec<C::Act>, bool, Vec<String>, impl Iterator<Item = (String, &'a C::Message)>)
where
    C: ExclusiveCore,
    C::Source: Copy + Tla,
{
    let (act, ended) = posture_step::exclusive_act(state.posture());
    let acts: Vec<_> = act.into_iter().collect();
    let hears: Vec<_> = sources.iter().filter_map(|source| {
        state.rank(*source).map(|rank| format!("[source |-> {}, rank |-> {rank}]", source.tla()))
    }).collect();
    let heard = news.iter().filter(move |(source, _)| tla_step::hears(state.rank(*source)))
        .map(|(source, message)| (source.tla(), message));
    let acting = tla_step::takes_answers(acts.len());
    let answered = answers.iter().filter(move |_| acting).map(|message| ("act".tla(), message));
    (acts, ended, hears, heard.chain(answered))
}

/// The module `name` of an exclusive actor: `Start`, and in `States` the reachable states by number, the first one first.
///
/// A state says its value, whether it has ended, its act, the sources it listens to with their places, and its `steps`:
/// one for each of `news` that it listens to, under the name of its source, and one for each of `answers` where it acts,
/// under the source `"act"`. The model says which answers an act can have. Panics like [`transitions`].
pub fn exclusive_transitions<C>(
    name: &str, start: C, sources: &[C::Source], news: &[(C::Source, C::Message)], answers: &[C::Message], limit: usize,
) -> String
where
    C: ExclusiveCore + Clone + Tla,
    C::Source: Copy + Tla,
    C::Message: Clone + Tla,
    C::Act: Tla,
{
    let mut numbers = BTreeMap::from([(start.tla(), 1)]);
    let mut open = VecDeque::from([start]);
    let mut states = Vec::new();
    while let Some(state) = open.pop_front() {
        let (acts, ended, hears, inputs) = exclusive_inputs(&state, sources, news, answers);
        let mut steps = Vec::new();
        for (source, message) in inputs {
            let next = state.clone().step(message.clone());
            let count = numbers.len();
            let to = *numbers.entry(next.tla()).or_insert_with(|| {
                assert!(tla_step::room_for_state(count, limit), "{name} reaches more than {limit} states");
                open.push_back(next);
                tla_step::next_number(count)
            });
            steps.push(format!("    [source |-> {source}, message |-> {}, to |-> {to}]", message.tla()));
        }
        states.push(format!(
            "  [is |-> {},\n   ended |-> {}, acts |-> {}, hears |-> {{{}}},\n   steps |-> {{\n{}}}]",
            state.tla(), tla_step::ended_literal(ended), set(acts), hears.join(", "), steps.join(",\n"),
        ));
    }
    format!(
        "---- MODULE {name} ----\n\\* Written from the running code by rtdb_effects::actor::tla.\n\
         Start == 1\n\nStates == <<\n{}\n>>\n====\n",
        states.join(",\n"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::exclusive::Posture;

    /// Counts to two and starts a bell when it gets there.
    #[derive(Clone)]
    struct Count(u8);
    #[derive(Clone)]
    struct Next;
    struct Bell;

    impl crate::actor::contract::Law<Next, Bell> for Count {}

    impl ActorCore<Next, Bell> for Count {
        fn step(self, Next: Next) -> (Self, Vec<Bell>) {
            match self.0 {
                2 => (self, Vec::new()),
                1 => (Self(2), vec![Bell]),
                low => (Self(low + 1), Vec::new()),
            }
        }
    }

    impl Tla for Count {
        fn tla(&self) -> String { self.0.to_string() }
    }
    impl Tla for Next {
        fn tla(&self) -> String { "next".tla() }
    }
    impl Tla for Bell {
        fn tla(&self) -> String { "bell".tla() }
    }

    #[test]
    fn every_reachable_state_has_a_row_for_every_message() {
        assert_eq!(transitions("Counting", Count(0), &[Next], 3), concat!(
            "---- MODULE Counting ----\n",
            "\\* Written from the running code by rtdb_effects::actor::tla.\n",
            "Start == 0\n\n",
            "Transitions == {\n",
            "  [from |-> 0, message |-> \"next\", to |-> 1, started |-> <<>>],\n",
            "  [from |-> 1, message |-> \"next\", to |-> 2, started |-> <<\"bell\">>],\n",
            "  [from |-> 2, message |-> \"next\", to |-> 2, started |-> <<>>]\n",
            "}\n====\n",
        ));
    }

    /// Works until it is told to stop, and hears that also in the middle of its act.
    #[derive(Clone, Copy)]
    enum Work { Working, Over }
    #[derive(Clone, Copy)]
    struct Stop;

    impl crate::actor::exclusive::ExclusiveLaw for Work {}

    impl ExclusiveCore for Work {
        type Source = Stop;
        type Message = Option<Stop>;
        type Act = Bell;

        fn step(self, message: Option<Stop>) -> Self {
            if message.is_some() { Self::Over } else { self }
        }
        fn posture(&self) -> Posture<Bell> {
            match self {
                Self::Working => Posture::Acting(Bell),
                Self::Over => Posture::Ended,
            }
        }
        fn rank(&self, Stop: Stop) -> Option<u8> {
            matches!(self, Self::Working).then_some(0)
        }
    }

    impl Tla for Work {
        fn tla(&self) -> String { if matches!(self, Self::Working) { "working" } else { "over" }.tla() }
    }
    impl Tla for Stop {
        fn tla(&self) -> String { "stop".tla() }
    }
    impl Tla for Option<Stop> {
        fn tla(&self) -> String { if self.is_some() { "stop" } else { "rung" }.tla() }
    }

    #[test]
    fn a_state_has_a_step_for_what_it_hears_and_for_what_its_act_answers() {
        assert_eq!(exclusive_transitions("Ringing", Work::Working, &[Stop], &[(Stop, Some(Stop))], &[None], 2), concat!(
            "---- MODULE Ringing ----\n",
            "\\* Written from the running code by rtdb_effects::actor::tla.\n",
            "Start == 1\n\n",
            "States == <<\n",
            "  [is |-> \"working\",\n",
            "   ended |-> FALSE, acts |-> {\"bell\"}, hears |-> {[source |-> \"stop\", rank |-> 0]},\n",
            "   steps |-> {\n",
            "    [source |-> \"stop\", message |-> \"stop\", to |-> 2],\n",
            "    [source |-> \"act\", message |-> \"rung\", to |-> 1]}],\n",
            "  [is |-> \"over\",\n",
            "   ended |-> TRUE, acts |-> {}, hears |-> {},\n",
            "   steps |-> {\n}]\n",
            ">>\n====\n",
        ));
    }

    #[test]
    #[should_panic(expected = "Counting reaches more than 2 states")]
    fn a_part_of_the_states_is_never_written() {
        transitions("Counting", Count(0), &[Next], 2);
    }
}
