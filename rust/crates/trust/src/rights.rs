use serde::{Deserialize, Deserializer, Serialize, Serializer, de::{SeqAccess, Visitor}, ser::SerializeSeq};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod set;
pub use set::{Grant, Right, RightSet, WritePath, WriteUse};

impl RightSet {
    pub fn iter(self) -> impl Iterator<Item = Right> {
        Right::ALL.into_iter().filter(move |right| self.contains(*right))
    }
}

impl From<Right> for RightSet {
    fn from(right: Right) -> Self {
        Self::only(right)
    }
}

impl FromIterator<Right> for RightSet {
    fn from_iter<T: IntoIterator<Item = Right>>(rights: T) -> Self {
        rights.into_iter().fold(Self::NONE, Self::with)
    }
}

impl Serialize for RightSet {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.bits().count_ones() as usize))?;
        for right in self.iter() {
            sequence.serialize_element(&right)?;
        }
        sequence.end()
    }
}

struct WireRights;

impl<'de> Visitor<'de> for WireRights {
    type Value = Option<RightSet>;

    fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("a sequence")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<Self::Value, A::Error> {
        // A longer list must repeat a right.
        // Finish reading it so a malformed element still fails before the distinctness check.
        let mut rights = Right::ALL;
        let mut count = 0usize;
        while let Some(right) = sequence.next_element::<Right>()? {
            if let Some(slot) = rights.get_mut(count) { *slot = right; }
            count = count.saturating_add(1);
        }
        Ok(rights.get(..count).and_then(RightSet::from_distinct))
    }
}

impl<'de> Deserialize<'de> for RightSet {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(WireRights)?.ok_or_else(|| serde::de::Error::custom("duplicate right in right set"))
    }
}

#[cfg(test)]
mod tests {
    use super::{Grant, Right, RightSet, WritePath, WriteUse};

    #[test]
    fn default_grant_refuses_every_right() {
        let held = RightSet::default();
        assert_eq!(held.bits(), 0);
        for right in Right::ALL {
            assert_eq!(held.grant(RightSet::only(right)), Grant::Refused);
        }
    }

    #[test]
    fn read_only_refusal_identifies_only_a_missing_write_for_a_reader() {
        let read = RightSet::only(Right::Read);
        let write = RightSet::only(Right::Write);
        assert_eq!(read.grant(write), Grant::ReadOnly);
        assert_eq!(read.grant(write.with(Right::Erase)), Grant::ReadOnly);
        assert_eq!(read.grant(RightSet::only(Right::Erase)), Grant::Refused);
        assert_eq!(RightSet::NONE.grant(write), Grant::Refused);
        assert_eq!(read.with(Right::Write).grant(write), Grant::Whole);
        assert_eq!(read.with(Right::Write).grant(write.with(Right::Erase)), Grant::Refused);
    }

    #[test]
    fn the_paths_differ_only_for_an_erase_alone_and_for_a_write_without_effects() {
        let of = |path, erases, writes, reads| RightSet::of_write(path, WriteUse { erases, writes, reads });
        let (read, write, erase) = (RightSet::only(Right::Read), RightSet::only(Right::Write), RightSet::only(Right::Erase));
        for path in [WritePath::Native, WritePath::Session, WritePath::Typed] {
            assert_eq!(of(path, false, true, false), write);
            assert_eq!(of(path, false, true, true), write.union(read));
            assert_eq!(of(path, true, true, false), write.union(erase));
        }
        assert_eq!(of(WritePath::Native, true, false, false), erase);
        assert_eq!(of(WritePath::Typed, true, false, false), erase);
        assert_eq!(of(WritePath::Session, true, false, false), erase.union(write));
        assert_eq!(of(WritePath::Native, false, false, false), read);
    }

    #[test]
    fn a_right_has_the_bit_of_its_ordinal() {
        for right in Right::ALL { assert_eq!(RightSet::only(right).bits(), 1 << right as u8); }
    }

    #[test]
    fn every_known_right_is_serialized_once_in_ordinal_order() {
        let all = RightSet::ALL.with(Right::Erase).with(Right::Export);
        assert_eq!(RightSet::from_distinct(&Right::ALL), Some(all));
        assert_eq!(
            serde_json::to_string(&all).unwrap(),
            r#"["read","write","handoff-writer","read-footprint","retire-pool","erase","export"]"#
        );
    }

    #[test]
    fn every_subset_uses_the_same_sequence_in_any_input_order() {
        for mask in 0..(1usize << Right::ALL.len()) {
            let mut list = Right::ALL.into_iter().enumerate().filter_map(|(i, right)| {
                (mask & (1usize << i) != 0).then_some(right)
            }).collect::<Vec<_>>();
            let set = RightSet::from_distinct(&list).unwrap();
            assert_eq!(serde_json::to_vec(&set).unwrap(), serde_json::to_vec(&list).unwrap());
            list.reverse();
            assert_eq!(serde_json::from_slice::<RightSet>(&serde_json::to_vec(&list).unwrap()).unwrap(), set);
            if let Some(&first) = list.first() {
                list.push(first);
                assert!(serde_json::from_slice::<RightSet>(&serde_json::to_vec(&list).unwrap()).is_err());
            }
        }
    }

    #[test]
    fn a_long_duplicate_sequence_still_checks_the_last_name() {
        let mut names = vec!["read"; 4096];
        let decode = |names: &[&str]| serde_json::from_slice::<RightSet>(&serde_json::to_vec(names).unwrap()).unwrap_err().to_string();
        assert!(decode(&names).contains("duplicate right in right set"));
        names.push("retired");
        assert_eq!(decode(&names), serde_json::from_slice::<Vec<Right>>(&serde_json::to_vec(&names).unwrap()).unwrap_err().to_string());
    }

    #[test]
    fn writer_handoff_and_database_write_are_independent_rights() {
        let handoff = RightSet::only(Right::Read).with(Right::HandoffWriter);
        let write: RightSet = [Right::Read, Right::Write].into_iter().collect();
        assert!(RightSet::only(Right::Read).is_subset_of(handoff));
        assert!(RightSet::NONE.is_subset_of(write));
        assert!(!handoff.is_subset_of(write));
        assert!(!write.is_subset_of(handoff));
        assert_eq!(RightSet::from_bits(write.bits()), Some(write));
        assert_eq!(RightSet::from_bits(0x4f), Some(RightSet::ALL));
        let wire = serde_json::to_string(&handoff).unwrap();
        assert_eq!(serde_json::from_str::<RightSet>(&wire).unwrap(), handoff);
        assert!(serde_json::from_str::<RightSet>(r#"["read","read"]"#).is_err());
    }

    #[test]
    fn retired_rights_are_rejected_in_masks_and_names() {
        for mask in [0x010, 0x020, 0x080, 0x100, 0x17f, 0x800] {
            assert_eq!(RightSet::from_bits(mask), None);
        }
        for names in [r#"["span"]"#, r#"["read-public-roots"]"#, r#"["escrow-hold"]"#, r#"["assert-reader-scope"]"#] {
            assert!(serde_json::from_str::<RightSet>(names).is_err());
        }
    }

    #[test]
    fn export_stays_outside_bootstrap_and_does_not_follow_read_write_or_erase() {
        let export = RightSet::only(Right::Export);
        assert_eq!(RightSet::from_bits(0x0400), Some(export));
        assert_eq!(serde_json::from_str::<RightSet>(r#"["export"]"#).unwrap(), export);
        let reads_writes_erases = RightSet::DATABASE_ALL.with(Right::Erase);
        for grant in [RightSet::ALL, RightSet::DATABASE_ALL, reads_writes_erases] {
            assert!(!grant.contains(Right::Export));
        }
    }

    #[test]
    fn erasure_is_an_explicit_right_outside_aggregate_grants() {
        let erase = RightSet::only(Right::Erase);
        assert_eq!(RightSet::from_bits(0x0200), Some(erase));
        assert_eq!(serde_json::from_str::<RightSet>(r#"["erase"]"#).unwrap(), erase);
        for grant in [RightSet::ALL, RightSet::DATABASE_ALL, RightSet::only(Right::Write)] {
            assert!(!grant.contains(Right::Erase));
        }
        assert!(!erase.contains(Right::Write));
    }
}
