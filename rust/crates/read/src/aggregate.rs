//! Aggregate requests and the inputs retained to check their answers.
use std::collections::BTreeMap;

use rtdb_index::{section::{ContributorDigest, WideSummary}, total::Overflow};
use rtdb_index_witness::witness::TotalWitness;
use rtdb_schema::model::Value;
use serde::{Deserialize, Serialize};

use crate::{
    count_contributors::shown_columns,
    filter::{Filter, tuple_expr::{GroupKey, group_key, shown::Shown}},
};

pub mod aggregate_prefix;
use aggregate_prefix::AggregateFields;

/// One measure of an aggregate. Nulls are skipped; an empty group's sum, minimum and maximum are `Null`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Measure {
    Count,
    Sum(String),
    Min(String),
    Max(String),
}

pub type Fields = BTreeMap<String, Value>;

/// The columns that an index entry holds, compared by the bytes that they show.
pub type Tuple = Shown<Fields>;
pub type GroupInputs = rtdb_storage_encoding::keyed::SharedMap<(GroupKey, Tuple), i64>;

/// Only a tuple that no memory holds has no bytes.
pub fn tuple(fields: Fields) -> Option<Tuple> {
    let bytes = shown_columns(&fields)?;
    Some(Shown::new(fields, bytes))
}

impl Serialize for Shown<Fields> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> { self.held().serialize(serializer) }
}

impl<'de> Deserialize<'de> for Shown<Fields> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        tuple(Fields::deserialize(deserializer)?).ok_or_else(|| serde::de::Error::custom("An index tuple has no bytes"))
    }
}

/// The group of one tuple. Only a key that no memory holds has none.
pub fn input_group(keys: &[String], fields: &Fields) -> Option<GroupKey> {
    group_key(keys.iter().map(|name| fields.get(name).cloned().unwrap_or(Value::Null)).collect())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoveredInputs {
    pub(crate) fields: AggregateFields,
    pub(crate) residual: Option<Filter>,
}

impl CoveredInputs {
    pub fn new(fields: AggregateFields, residual: Option<Filter>) -> Self { Self { fields, residual } }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SummaryWitness {
    Count { covered: Option<CoveredInputs>, count: u64, contributors: ContributorDigest },
    Groups {
        covered: CoveredInputs, keys: Vec<String>, measures: Vec<Measure>, inputs: GroupInputs, contributors: ContributorDigest,
    },
    Total(TotalWitness),
}

impl SummaryWitness {
    pub fn total(total: &WideSummary, overflow: Overflow, contributors: ContributorDigest) -> Self {
        Self::Total(TotalWitness::new(total, overflow, contributors))
    }
}
