//! R123 owner register and the authenticated owner sections used to replay it.

use std::sync::Arc;

use prost::Message;
use rtdb_value::{
    coord::Version,
    error::Result,
    schema::{Schema, SchemaId},
};

use rtdb_history::{
    admission::{SchemaAdmitted, SchemaInventory},
    edep::RecordedCoverFloor,
};
pub use rtdb_history::edep::{
    CoverDomain, CoverFloor, CoverFloorVerifier, EdepCoverStamp, EdepEntry, MAX_EDEP_ENTRIES,
    SurvivorPrefix, VerifiedCoverFloor,
};

use super::{DbHead, IndexHead, snapshots::{invalid, malformed}};
use crate::{
    proto,
    schemas::{
        EDEP_COVER_REGISTER_ID, EDEP_COVER_REGISTER_NAME, EDEP_COVER_STAMP_ID,
        EDEP_COVER_STAMP_NAME,
    },
};

/// The admitted dependency carried alongside an authenticated owner record.
/// Decode only after authenticating the owner entry containing this section.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EdepCoverSection(pub EdepCoverStamp);

impl Schema for EdepCoverSection {
    const NAME: &'static str = EDEP_COVER_STAMP_NAME;
    const ID: SchemaId = EDEP_COVER_STAMP_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(encode_stamp(&self.0).encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        decode_authenticated_stamp(proto::EdepCoverStamp::decode(bytes).map_err(malformed)?)
            .map(Self)
    }
}

/// The restore order whose cut was already head when this Beacon was admitted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EdepHeadRestore {
    pub cut: Version,
    pub retry_digest: [u8; 32],
}

impl Schema for EdepHeadRestore {
    const NAME: &'static str = crate::schemas::EDEP_HEAD_RESTORE_NAME;
    const ID: SchemaId = crate::schemas::EDEP_HEAD_RESTORE_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::EdepHeadRestore { cut: self.cut.0, retry_digest: self.retry_digest.to_vec() }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::EdepHeadRestore::decode(bytes).map_err(malformed)?;
        let retry_digest = wire.retry_digest.try_into().map_err(|_| invalid("A stamped head restore has an invalid retry digest"))?;
        Ok(Self { cut: Version(wire.cut), retry_digest })
    }
}

impl EdepHeadRestore {
    pub fn entry(self, cover: EdepCoverStamp) -> Result<rtdb_history::Entry> {
        use rtdb_value::schema::Framed;

        rtdb_history::Entry::new(vec![
            Framed::encode(&self)?.into_untyped(),
            Framed::encode(&EdepCoverSection(cover))?.into_untyped(),
        ])
    }

    pub fn read(entry: &rtdb_history::Entry) -> Result<Option<(Self, EdepCoverStamp)>> {
        let Some(marker) = entry.decode_section::<Self>()? else { return Ok(None) };
        let cover = entry.decode_section::<EdepCoverSection>()?
            .ok_or_else(|| invalid("A stamped head restore requires its cover"))?;
        Ok(Some((marker, cover.0)))
    }
}

/// The owner's first stamped value and the strict increases on its retained version line.
/// Decode only after authenticating the checkpoint containing this register.
#[derive(Clone, Debug, Default)]
pub struct EdepRegister(Arc<Vec<(Version, EdepCoverStamp)>>);

impl EdepRegister {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn at(&self, cut: Version) -> Option<&EdepCoverStamp> {
        let through = self.0.partition_point(|(at, _)| *at <= cut);
        self.0[..through].last().map(|(_, stamp)| stamp)
    }

    /// Join the contribution at its owner cut. An unchanged value at the same cut is a retry.
    /// A change from several contributors at one cut is folded as one stamp by the caller.
    pub fn join_at(&mut self, version: Version, stamp: &EdepCoverStamp) -> Result<bool> {
        if version.0 == 0 || self.0.last().is_some_and(|(at, _)| *at > version) {
            return Err(invalid(
                "An erasure dependency stamp requires a current owner version",
            ));
        }
        let held = self.0.last().map(|(_, held)| held);
        let joined = held.map_or_else(|| Ok(stamp.clone()), |held| held.join(stamp))?;
        if held.is_some_and(|held| !held.strictly_covered_by(&joined)) {
            return Ok(false);
        }
        if self.0.last().is_some_and(|(at, _)| *at == version) {
            return Err(invalid(
                "An erasure dependency increase requires a new owner version",
            ));
        }
        Arc::make_mut(&mut self.0).push((version, joined));
        Ok(true)
    }

    pub fn rewind(&mut self, cap: Version) {
        let through = self.0.partition_point(|(at, _)| *at <= cap);
        if through < self.0.len() {
            Arc::make_mut(&mut self.0).truncate(through);
        }
    }

    pub(super) fn through(&self, cap: Version) -> Self {
        let mut capped = self.clone();
        capped.rewind(cap);
        capped
    }

    pub fn trim_below(&mut self, floor: Version) {
        let through = self.0.partition_point(|(at, _)| *at <= floor);
        if through > 1 {
            Arc::make_mut(&mut self.0).drain(..through - 1);
        }
    }

    pub fn require_through(&self, cut: Version) -> Result<()> {
        if self.0.last().is_some_and(|(at, _)| *at > cut) {
            return Err(invalid("An erasure dependency snapshot exceeds its cut"));
        }
        Ok(())
    }
}

impl Schema for EdepRegister {
    const NAME: &'static str = EDEP_COVER_REGISTER_NAME;
    const ID: SchemaId = EDEP_COVER_REGISTER_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let increases = self
            .0
            .iter()
            .map(|(version, stamp)| proto::edep_cover_register::Increase {
                version: version.0,
                stamp: Some(encode_stamp(stamp)),
            })
            .collect();
        Ok(proto::EdepCoverRegister { increases }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::EdepCoverRegister::decode(bytes).map_err(malformed)?;
        let mut increases = Vec::new();
        for increase in wire.increases {
            let version = Version(increase.version);
            let stamp = decode_authenticated_stamp(
                increase
                    .stamp
                    .ok_or_else(|| invalid("An erasure dependency increase requires a stamp"))?,
            )?;
            if version.0 == 0
                || increases
                    .last()
                    .is_some_and(|(at, held): &(Version, EdepCoverStamp)| {
                        *at >= version || !held.strictly_covered_by(&stamp)
                    })
            {
                return Err(invalid(
                    "An erasure dependency snapshot requires strict increases",
                ));
            }
            increases.push((version, stamp));
        }
        Ok(Self(Arc::new(increases)))
    }
}

fn encode_stamp(stamp: &EdepCoverStamp) -> proto::EdepCoverStamp {
    let floor = stamp.witness().map(|floor| {
        let record = floor.recorded();
        proto::edep_cover_stamp::Floor {
            witness_digest: record.witness_digest.to_vec(),
            signed_floor: record.signed_floor.clone(),
            verifier_spki: record.verifier_spki.clone(),
        }
    });
    let entries = stamp
        .entries()
        .iter()
        .map(|entry| proto::edep_cover_stamp::Entry {
            bits: entry.prefix.bits(),
            depth: u32::from(entry.prefix.depth()),
            version: entry.version,
        })
        .collect();
    proto::EdepCoverStamp {
        c: stamp.c(),
        floor,
        entries,
    }
}

fn decode_authenticated_stamp(wire: proto::EdepCoverStamp) -> Result<EdepCoverStamp> {
    let record = wire
        .floor
        .map(|floor| -> Result<_> {
            Ok(RecordedCoverFloor {
                witness_digest: floor.witness_digest.try_into().map_err(|_| {
                    invalid("An erasure dependency witness requires a 32-byte digest")
                })?,
                signed_floor: floor.signed_floor,
                verifier_spki: floor.verifier_spki,
            })
        })
        .transpose()?;
    if wire.entries.len() > MAX_EDEP_ENTRIES {
        return Err(invalid("An erasure dependency exceeds the four-entry cap"));
    }
    let entries = wire
        .entries
        .into_iter()
        .map(|entry| {
            let depth =
                u8::try_from(entry.depth).map_err(|_| invalid("Invalid survivor prefix depth"))?;
            Ok(EdepEntry {
                prefix: SurvivorPrefix::new(entry.bits, depth)?,
                version: entry.version,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    EdepCoverStamp::replay_authenticated(wire.c, record, entries)
}

impl IndexHead {
    /// The cover register on this owner's surviving line at a retained cut.
    pub fn edep_cover_at(&self, cut: Version) -> Option<&EdepCoverStamp> {
        self.edep_cover.at(cut)
    }

    pub(super) fn fold_edep_cover_stamp(
        &mut self, stamp: &EdepCoverSection, inventory: &SchemaInventory,
    ) -> Result<()> {
        self.join_edep_cover_at(self.cut.basis.version(), &stamp.0, inventory)
    }

    fn join_edep_cover_at(
        &mut self, version: Version, stamp: &EdepCoverStamp, inventory: &SchemaInventory,
    ) -> Result<()> {
        for (family, id) in [
            (EdepCoverSection::NAME, EdepCoverSection::ID),
            (EdepRegister::NAME, EdepRegister::ID),
        ] {
            if !self.admitted.schemas().any(|entry| entry == (family, id)) {
                self.admitted = self.admitted.apply(SchemaAdmitted::from_single(family, id), inventory)?;
            }
        }
        self.edep_cover.join_at(version, stamp)?;
        Ok(())
    }
}

impl DbHead {
    /// Folds the stamp paired with the committing owner record at this head's cut.
    pub fn with_edep_cover_stamp(&self, stamp: &EdepCoverSection) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().fold_edep_cover_stamp(stamp, &crate::catalog::roots::host_inventory())?;
        Ok(next)
    }

    /// Folds an ordinary merge's final giver register at its durable Adopted.
    pub fn with_merge_edep_cover(&self, at: Version, section: Option<&rtdb_value::schema::Framed>) -> Result<Self> {
        let Some(section) = section else { return Ok(self.clone()) };
        let stamp: EdepCoverSection = section.decode()?;
        self.with_edep_cover_at(at, Some(&stamp.0))
    }

    /// Joins a lifecycle stamp at its first new version, after inheriting or rewinding the owner.
    pub fn with_edep_cover_at(&self, at: Version, stamp: Option<&EdepCoverStamp>) -> Result<Self> {
        let Some(stamp) = stamp else { return Ok(self.clone()) };
        let mut next = self.clone();
        next.index_mut().join_edep_cover_at(at, stamp, &crate::catalog::roots::host_inventory())?;
        Ok(next)
    }

    pub fn with_stamped_restore_head(&self, at: Version, stamp: &EdepCoverStamp, birth: bool) -> Result<Self> {
        use rtdb_value::coord::{Cut, TimedCut};

        let head = self.head();
        let advanced = self.advance(TimedCut {
            basis: Cut::new(head.basis.database_id(), at.0),
            system_time: head.system_time,
        })?.admit_schemas(
            SchemaAdmitted::from_single(EdepHeadRestore::NAME, EdepHeadRestore::ID),
            &crate::catalog::roots::host_inventory(),
        )?;
        if birth {
            advanced.with_edep_cover_at_birth(at, stamp)
        } else {
            advanced.with_edep_cover_at(at, Some(stamp))
        }
    }

    fn with_edep_cover_at_birth(&self, at: Version, stamp: &EdepCoverStamp) -> Result<Self> {
        let Some((version, held)) = self.index().edep_cover.0.last() else {
            return self.with_edep_cover_at(at, Some(stamp));
        };
        if *version != at {
            return self.with_edep_cover_at(at, Some(stamp));
        }
        let joined = held.join(stamp)?;
        if !held.strictly_covered_by(&joined) {
            return Ok(self.clone());
        }
        let mut next = self.clone();
        let increases = Arc::make_mut(&mut next.index_mut().edep_cover.0);
        increases.last_mut().expect("the unwritten birth has a cover").1 = joined;
        Ok(next)
    }

    /// The registered source images of a composed birth each contribute their value at the certified cut.
    pub fn with_inherited_edep_cover<'a>(
        &self, cut: Version, owners: impl IntoIterator<Item = &'a IndexHead>,
    ) -> Result<Self> {
        let stamps = owners.into_iter().filter_map(|owner| owner.edep_cover_at(cut));
        let inherited = EdepCoverStamp::join_all(stamps)?;
        let mut next = self.clone();
        next.index_mut().edep_cover = EdepRegister::default();
        next.with_edep_cover_at(cut, inherited.as_ref())
    }

    /// Copies the giver's as-of-Place register to a newly split owner.
    pub fn with_split_edep_cover(&self, giver: &IndexHead, place: Version) -> Result<Self> {
        self.with_flushed_edep_cover(place, [giver])
    }

    /// Folds the sealed giver stamps at their common Place before the receiver can write past it.
    pub(crate) fn with_flushed_edep_cover<'a>(
        &self, place: Version, givers: impl IntoIterator<Item = &'a IndexHead>,
    ) -> Result<Self> {
        if place.0 == 0 || place.0 > self.shard_placement().version() {
            return Err(invalid("An erasure dependency carry requires a folded Place"));
        }
        let mut stamps = givers.into_iter().filter_map(|giver| giver.edep_cover_at(place));
        let Some(first) = stamps.next() else {
            return Ok(self.clone());
        };
        let carried = stamps.try_fold(first.clone(), |carried, stamp| carried.join(stamp))?;
        let mut next = self.clone();
        next.index_mut().join_edep_cover_at(place, &carried, &crate::catalog::roots::host_inventory())?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests;
