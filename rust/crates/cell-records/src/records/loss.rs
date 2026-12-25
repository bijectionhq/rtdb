//! Declared loss and the surviving cut named in its evidence.

use super::*;

/// A declared loss: the successor that continues the history, and the prefix shared with it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossRecord {
    pub successor: Db,
    /// `None` when nobody recorded the shared prefix before the disposal of the successor deleted what tells it. This is an
    /// answer to the owner of the database and no basis for a decision on legal holds, which take the position of a loss from
    /// the End of the lost log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surviving: Option<SurvivingCut>,
    pub stage: LossStage,
}

impl LossRecord {
    pub fn decided(successor: Db, surviving: Option<SurvivingCut>) -> Self {
        Self { successor, surviving, stage: LossStage::Decided }
    }
}

/// Whether the `End{successor, lost}` that decides a [`LossRecord`] is known to be sealed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LossStage {
    Pending,
    Decided,
}

/// The highest commit position a lost database and its successor share, and the system time of its last batch at or below it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SurvivingCut {
    pub position: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_micros: Option<i64>,
}

impl SurvivingCut {
    /// The cut at `position`. An empty prefix has no batch, so it has no time.
    pub fn at(position: u64, time_micros: Option<i64>) -> Self {
        Self { position, time_micros: super::life_step::surviving_time(position, time_micros) }
    }
}

/// The cut `C` a home-loss successor continues (SHARD-v2 R60 §1, S7): a version of the lost database's one version line, and its time
/// where a surviving root records one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossCut {
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_micros: Option<i64>,
}

/// The interval `(after, through]` of the version line a home loss undid (SHARD-v2 R60 H2, S7), with the owners, by shard number,
/// that had a write in it: a survivor's acknowledgement in it made before its transient seat fenced it is undone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UndoneInterval {
    pub after: u64,
    pub through: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owners: Vec<u32>,
}

/// The cause a home-loss receipt names (SHARD-v2 R60 S7): the lost home, the successor `D′` born at N = 1, and `D′`'s first version
/// `F′` (RV2), above every version the lost database ever issued.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LostHome {
    pub lost: Db,
    pub successor: Db,
    pub first_version: u64,
}
