use std::{collections::BTreeSet, fmt};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum FaultClasses {
    Single(String),
    Pair { first: String, second: String },
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct FaultTarget {
    phase: String,
    classes: FaultClasses,
}

impl FaultTarget {
    pub fn phase(&self) -> &str {
        &self.phase
    }

    pub fn classes(&self) -> &FaultClasses {
        &self.classes
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum TargetError {
    Header,
    InvalidRow { line: usize },
    Duplicate { line: usize },
    NoGatingTargets,
}

impl fmt::Display for TargetError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Header => write!(formatter, "Expected whole-cell planning targets version 1"),
            Self::InvalidRow { line } => {
                write!(formatter, "Invalid planning target on line {line}")
            }
            Self::Duplicate { line } => {
                write!(formatter, "Duplicate planning target on line {line}")
            }
            Self::NoGatingTargets => write!(formatter, "The registry has no gating targets"),
        }
    }
}

impl std::error::Error for TargetError {}

#[derive(Debug)]
pub struct PlanTargets {
    gating: Vec<FaultTarget>,
    red: Vec<FaultTarget>,
}

impl PlanTargets {
    pub fn from_registry(export: &str) -> Result<Self, TargetError> {
        let mut lines = export.lines();
        if lines.next() != Some("rtdb-cell-targets-v1") {
            return Err(TargetError::Header);
        }
        let mut gating = Vec::new();
        let mut red = Vec::new();
        let mut seen = BTreeSet::new();
        for (index, row) in lines.enumerate() {
            let line = index + 2;
            let mut fields = row.split('\t');
            let kind = fields.next().ok_or(TargetError::InvalidRow { line })?;
            let phase = fields
                .next()
                .filter(|field| {
                    !field.is_empty() && field.bytes().all(|byte| byte.is_ascii_alphanumeric())
                })
                .ok_or(TargetError::InvalidRow { line })?;
            let first = fields
                .next()
                .filter(|field| class_name(field))
                .ok_or(TargetError::InvalidRow { line })?;
            let (classes, destination) = match (kind, fields.next(), fields.next()) {
                ("cell", None, None) => (FaultClasses::Single(first.to_owned()), &mut gating),
                ("red", None, None) => (FaultClasses::Single(first.to_owned()), &mut red),
                ("pair", Some(second), None) if class_name(second) && first != second => {
                    let classes = FaultClasses::Pair {
                        first: first.min(second).to_owned(),
                        second: first.max(second).to_owned(),
                    };
                    (classes, &mut gating)
                }
                _ => return Err(TargetError::InvalidRow { line }),
            };
            let target = FaultTarget {
                phase: phase.to_owned(),
                classes,
            };
            if !seen.insert(target.clone()) {
                return Err(TargetError::Duplicate { line });
            }
            destination.push(target);
        }
        if gating.is_empty() {
            return Err(TargetError::NoGatingTargets);
        }
        Ok(Self { gating, red })
    }

    pub fn for_seed(&self, seed: u64) -> &FaultTarget {
        &self.gating[(seed % self.gating.len() as u64) as usize]
    }

    pub fn red(&self) -> &[FaultTarget] {
        &self.red
    }
}

fn class_name(field: &str) -> bool {
    if field == "FC-ZONE+1" {
        return true;
    }
    field.strip_prefix("FC-").is_some_and(|name| {
        name.split('-').all(|word| {
            !word.is_empty()
                && word
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        })
    })
}

pub fn component_seed(seed: u64, component: u64) -> u64 {
    let seed = seed.wrapping_add(component.wrapping_mul(0xA24B_AED4_963E_E407));
    let mixed = (seed ^ 0x5DEE_CE66_D1CE_4E5B).wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    mixed ^ (mixed >> 31)
}
