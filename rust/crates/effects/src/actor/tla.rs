//! The transitions of an [`ActorCore`] as a TLA+ module, taken from the running code.
//!
//! [`transitions`] steps the core from its first state through every state that a finite set of messages reaches, and
//! writes what each step did as one row. `verification/tla/ActorDrive.tla` is the loop of [`drive`](super::drive) over
//! such rows, so TLC checks the interleavings of the step that ships and of no second description of it.

use std::collections::{BTreeSet, VecDeque};

use super::contract::ActorCore;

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
        assert!(self.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'), "{self:?} needs no escape in TLA+");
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
            rows.insert(format!(
                "  [from |-> {}, message |-> {}, to |-> {to}, started |-> <<{}>>]",
                state.tla(), message.tla(), started.join(", "),
            ));
            if reached.insert(to) {
                assert!(reached.len() <= limit, "{name} reaches more than {limit} states");
                open.push_back(next);
            }
        }
    }
    let rows: Vec<_> = rows.into_iter().collect();
    format!(
        "---- MODULE {name} ----\n\\* Written from the running code by rtdb_effects::actor::tla.\n\
         Start == {first}\n\nTransitions == {{\n{}\n}}\n====\n",
        rows.join(",\n"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Counts to two and starts a bell when it gets there.
    #[derive(Clone)]
    struct Count(u8);
    #[derive(Clone)]
    struct Next;
    struct Bell;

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

    #[test]
    #[should_panic(expected = "Counting reaches more than 2 states")]
    fn a_part_of_the_states_is_never_written() {
        transitions("Counting", Count(0), &[Next], 2);
    }
}
