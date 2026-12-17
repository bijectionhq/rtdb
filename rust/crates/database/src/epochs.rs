//! A committed root head is a conservative epoch for every application dependency.
//! Restore appends a marker on the version line. A new database has a new id.
//! An ancestor mask can change without a local commit, so descendants cannot use this epoch.

pub const EXPECT_EPOCHS_HEADER: &str = "x-rtdb-expect-epochs";
pub const OBSERVED_EPOCHS_HEADER: &str = "x-rtdb-observed-epochs";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpectedEpochs {
    Observe,
    At(u64),
}

impl ExpectedEpochs {
    pub fn parse(raw: &str) -> Option<Self> {
        if raw == "cut" {
            return Some(Self::Observe);
        }
        let value = raw.strip_prefix("cut=")?;
        let position = value.parse::<u64>().ok()?;
        (value == position.to_string()).then_some(Self::At(position))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObservedEpochs(pub u64);

impl ObservedEpochs {
    pub fn to_header_value(self) -> String {
        format!("cut={}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::{ExpectedEpochs, ObservedEpochs};

    #[test]
    fn only_a_complete_position_is_a_predicate() {
        assert_eq!(ExpectedEpochs::parse("cut"), Some(ExpectedEpochs::Observe));
        for position in [0, 1, u64::MAX] {
            assert_eq!(ExpectedEpochs::parse(&ObservedEpochs(position).to_header_value()), Some(ExpectedEpochs::At(position)));
        }
        for invalid in ["", "c=0", "gb=1", "cut=", "cut=01", "cut=1,cut=1", "cut=+1"] {
            assert_eq!(ExpectedEpochs::parse(invalid), None);
        }
    }
}
