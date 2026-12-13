//! Custody dependency observations use the same opening as their admitted cut.

use rtdb_history::evidence::{EvidenceTag, PlacedEvidence};
use rtdb_value::error::{Anomaly, Result};

use super::certificate::{CERTIFICATE_INVALID, CutVerifier, require};
use crate::data::v1::{self as wire, CutCertificate, EdepEvidence, PlacedEdepEvidence, cut_certificate, edep_evidence};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Opening {
    SingleLog,
    CriticalPlaced,
}

impl Opening {
    pub fn from_placed(placed: bool) -> Self {
        if placed { Self::CriticalPlaced } else { Self::SingleLog }
    }

    pub fn of(cut: &CutCertificate) -> Result<Self> {
        match &cut.opening {
            Some(cut_certificate::Opening::SingleLog(_)) => Ok(Self::SingleLog),
            Some(cut_certificate::Opening::CriticalPlaced(_)) => Ok(Self::CriticalPlaced),
            None => Err(invalid("The custody dependency's cut has no opening")),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Observation {
    Base(u64),
    CriticalPlaced(PlacedEvidence),
}

/// Opens the envelope after the caller has bound its cut and selection to the reply.
pub fn admit(
    evidence: Option<&EdepEvidence>, opening: Option<Opening>, verifier: Option<&'static dyn CutVerifier>,
) -> Result<Option<(Opening, u64)>> {
    let Some(evidence) = evidence else { return Ok(None) };
    let (actual, version) = match evidence.observation.as_ref() {
        Some(edep_evidence::Observation::Base(version)) => (Opening::SingleLog, *version),
        Some(edep_evidence::Observation::CriticalPlaced(wire)) => {
            if opening == Some(Opening::SingleLog) {
                return Err(invalid("The custody dependency disagrees with its cut opening"));
            }
            let (_, version) = require(verifier)?.admit_edep(wire)?;
            (Opening::CriticalPlaced, version)
        }
        None => return Err(invalid("The custody dependency has no observation")),
    };
    if opening.is_some_and(|expected| actual != expected) {
        return Err(invalid("The custody dependency disagrees with its cut opening"));
    }
    Ok(Some((actual, version)))
}

impl wire::Refusal {
    /// Admits the refusal's dependency evidence and all examined registry owners before use.
    pub fn admitted_edep(&self, verifier: Option<&'static dyn CutVerifier>) -> Result<Option<(Opening, u64)>> {
        let observation = admit(self.edep_evidence.as_ref(), None, verifier)?;
        for owner in &self.registry_owners {
            owner.admitted_edep(verifier)?;
        }
        Ok(observation)
    }
}

impl wire::refusal::RegistryOwnerEvidence {
    /// Admits the observation of a placed registry owner.
    pub fn admitted_edep(&self, verifier: Option<&'static dyn CutVerifier>) -> Result<Option<(Opening, u64)>> {
        admit(self.edep_evidence.as_ref(), Some(Opening::CriticalPlaced), verifier)
    }
}

macro_rules! admit_coordinate_evidence {
    ($($carrier:ty),+ $(,)?) => {$(
        impl $carrier {
            /// Admits the dependency at the reported coordinate, whose opening is carried by the observation.
            pub fn admitted_edep(&self, verifier: Option<&'static dyn CutVerifier>) -> Result<Option<(Opening, u64)>> {
                admit(self.edep_evidence.as_ref(), None, verifier)
            }
        }
    )+};
}

admit_coordinate_evidence!(
    wire::WitnessInvalidated,
    wire::PlaceCensusReply,
    wire::FamilyMemberPageReply,
    wire::OwnerCounterPage,
);

/// Renders the version observed by the cut's authenticated runtime.
pub fn encode(
    dependency: Option<u64>, opening: Opening, verifier: Option<&'static dyn CutVerifier>,
) -> Result<Option<EdepEvidence>> {
    let Some(version) = dependency else { return Ok(None) };
    let observation = match opening {
        Opening::SingleLog => Observation::Base(version),
        Opening::CriticalPlaced => Observation::CriticalPlaced(require(verifier)?.carry_edep(version)),
    };
    let wire = match observation {
        Observation::Base(version) => edep_evidence::Observation::Base(version),
        Observation::CriticalPlaced(evidence) => {
            edep_evidence::Observation::CriticalPlaced(require(verifier)?.encode_edep(&evidence)?)
        }
    };
    Ok(Some(EdepEvidence { observation: Some(wire) }))
}

/// A read's dependency-bearing footprints belong to its own opening.
pub fn check_footprints(
    page: &crate::data::v1::ReadPage, opening: Option<Opening>, verifier: Option<&'static dyn CutVerifier>,
) -> Result<()> {
    use crate::data::v1::answer::{Answer, section_page::Fragment};
    for answer in &page.answers {
        let footprint = match &answer.answer {
            Some(Answer::Rows(rows) | Answer::Ranked(rows)) => rows.footprint.as_ref(),
            Some(Answer::Nearest(rows)) => rows.footprint.as_ref(),
            Some(Answer::Fused(rows)) => {
                for component in &rows.components {
                    admit(component.footprint.as_ref().and_then(|f| f.edep_evidence.as_ref()), opening, verifier)?;
                }
                rows.footprint.as_ref()
            }
            Some(Answer::SectionPage(page)) => match &page.fragment {
                Some(Fragment::Rows(rows)) => rows.footprint.as_ref(),
                _ => None,
            },
            _ => None,
        };
        for footprint in footprint.into_iter().chain(answer.summary_footprint.as_ref()) {
            admit(footprint.edep_evidence.as_ref(), opening, verifier)?;
        }
    }
    Ok(())
}

pub(super) fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(CERTIFICATE_INVALID, message)
}

pub fn carry_wire(wire: &PlacedEdepEvidence) -> PlacedEvidence {
    use prost::Message;
    PlacedEvidence::framed(EvidenceTag::CUSTODY_EDEP, wire.encode_to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn public_carriers_encode_the_reserved_scalar_cutover_numbers() {
        use crate::{cell::v1 as cell, data::v1 as data};
        macro_rules! stamped {
            ($package:ident, $ty:ident, $expected:expr) => {{
                let request = $package::$ty { custody_edep: Some(0), ..Default::default() };
                assert_eq!(request.encode_to_vec(), $expected);
                assert_eq!($package::$ty::decode($expected.as_slice()).unwrap().custody_edep, Some(0));
                assert!($package::$ty::default().encode_to_vec().is_empty());
            }};
        }
        stamped!(data, SubmitRequest, [0xd8, 1, 0]);
        stamped!(data, PublishRequest, [0x70, 0]);
        stamped!(cell, CreateRequest, [0x68, 0]);
        stamped!(cell, ForkRequest, [0x80, 1, 0]);
        stamped!(cell, RestoreRequest, [0x40, 0]);

        let base = encode(Some(0), Opening::SingleLog, None).unwrap();
        macro_rules! observed {
            ($module:ident, $ty:ident, $key:expr) => {{
                let value = $module::$ty { edep_evidence: base.clone(), ..Default::default() };
                let bytes = [$key.as_slice(), &[2, 8, 0]].concat();
                assert_eq!(value.encode_to_vec(), bytes);
                assert_eq!($module::$ty::decode(bytes.as_slice()).unwrap().edep_evidence, base);
                assert!($module::$ty::default().encode_to_vec().is_empty());
            }};
        }
        observed!(data, ReadPage, [0x82, 1]);
        observed!(data, ReadFootprint, [0x5a]);
        observed!(data, RowChangePage, [0x8a, 1]);
        observed!(data, WitnessInvalidated, [0x2a]);
        observed!(data, OwnerCompleteThrough, [0x52]);
        observed!(data, Refusal, [0xea, 8]);
        use data::refusal;
        observed!(refusal, RegistryOwnerEvidence, [0x22]);
        observed!(data, PlaceCensusReply, [0x42]);
        observed!(data, FamilyMemberPageReply, [0x52]);
        observed!(data, OwnerCounterPage, [0x52]);
    }

    #[test]
    fn zero_envelope_is_distinct_from_absence_and_requires_its_cut_arm() {
        let wire = encode(Some(0), Opening::SingleLog, None).unwrap().unwrap();
        assert_eq!(wire.encode_to_vec(), [8, 0]);
        assert_eq!(admit(Some(&wire), Some(Opening::SingleLog), None).unwrap(), Some((Opening::SingleLog, 0)));
        assert_eq!(admit(None, Some(Opening::SingleLog), None).unwrap(), None);
        assert_eq!(admit(Some(&wire), Some(Opening::CriticalPlaced), None).unwrap_err().code, CERTIFICATE_INVALID);
        assert_eq!(admit(Some(&EdepEvidence::default()), None, None).unwrap_err().code, CERTIFICATE_INVALID);
        let placed = EdepEvidence {
            observation: Some(edep_evidence::Observation::CriticalPlaced(PlacedEdepEvidence { version: Some(0) })),
        };
        assert_eq!(placed.encode_to_vec(), [18, 2, 8, 0]);
        assert_eq!(admit(Some(&placed), Some(Opening::SingleLog), None).unwrap_err().code, CERTIFICATE_INVALID);
        assert_eq!(admit(Some(&placed), Some(Opening::CriticalPlaced), None).unwrap_err().code, super::super::certificate::UNSUPPORTED_CUT_EXTENSION);
    }
}
