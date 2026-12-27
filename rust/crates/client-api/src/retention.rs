//! Public retention choices and the reason a collection stopped.
use rtdb_history::history_pin as history;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PinClass { Read, Durable, System }

impl PinClass {
    pub fn number(self) -> i32 { history::PinClass::from(self).number() }
}

impl From<PinClass> for history::PinClass {
    fn from(class: PinClass) -> Self {
        match class {
            PinClass::Read => Self::Read,
            PinClass::Durable => Self::Durable,
            PinClass::System => Self::System,
        }
    }
}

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

impl<Cut> From<history::RaisedFloor<Cut>> for RaisedFloor<Cut> {
    fn from(answer: history::RaisedFloor<Cut>) -> Self {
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
        Self { floor: answer.floor, clamp }
    }
}
