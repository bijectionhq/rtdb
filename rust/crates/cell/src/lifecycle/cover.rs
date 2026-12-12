//! Admitted covers carried by authenticated lifecycle acts.

use rtdb_fold_persisted::history::edep_cover::EdepCoverSection;
use rtdb_history::edep::EdepCoverStamp;
use rtdb_value::schema::Schema;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub(crate) fn serialize<S: Serializer>(cover: &Option<EdepCoverStamp>, serializer: S) -> Result<S::Ok, S::Error> {
    cover.as_ref().map(|cover| EdepCoverSection(cover.clone()).encode()).transpose()
        .map_err(serde::ser::Error::custom)?.serialize(serializer)
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<EdepCoverStamp>, D::Error> {
    let encoded = Option::<Vec<u8>>::deserialize(deserializer)?;
    encoded.as_deref().map(EdepCoverSection::try_decode).transpose()
        .map(|cover| cover.map(|section| section.0)).map_err(serde::de::Error::custom)
}
