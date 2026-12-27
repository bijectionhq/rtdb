//! Public retention choices and the reason a collection stopped.
use rtdb_history::history_pin as history;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FloorHolder { Hold, ScopedHold, PinnedCut, ForkBirth, TieGroup }

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FloorClamp {
    pub holder: FloorHolder,
    pub at: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RaisedFloor<Cut> {
    pub floor: Cut,
    pub clamp: Option<FloorClamp>,
}

impl<T> From<history::RaisedFloor<T>> for RaisedFloor<crate::Cut> where T: Into<crate::Cut> {
    fn from(answer: history::RaisedFloor<T>) -> Self {
        use history::FloorHolder as Held;
        let clamp = answer.clamp.map(|held| FloorClamp {
            at: held.at,
            holder: match held.holder {
                Held::Hold => FloorHolder::Hold,
                Held::ScopedHold => FloorHolder::ScopedHold,
                Held::PinnedCut => FloorHolder::PinnedCut,
                Held::ForkBirth => FloorHolder::ForkBirth,
                Held::TieGroup => FloorHolder::TieGroup,
            },
        });
        Self { floor: answer.floor.into(), clamp }
    }
}
