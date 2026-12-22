//! Custody dependency observations use the same opening as their admitted cut.

use rtdb_value::error::{Anomaly, Result};

use observation::{Flaw, Sent, observed};
use super::certificate::{CERTIFICATE_INVALID, unsupported_extension};
use crate::data::v1::{self as wire, CutCertificate, EdepEvidence, cut_certificate, edep_evidence};

pub mod observation;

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
            None => Err(invalid("The custody dependency's cut has no opening")),
        }
    }
}

/// Opens the dependency of a page at `cut`, after the caller has bound its cut and selection to the reply. `None` is the
/// server's word that it observed no version up to the cut. A page without a dependency is refused.
pub fn admit(
    evidence: Option<&EdepEvidence>, opening: Option<Opening>, cut: u64,
) -> Result<Option<(Opening, u64)>> {
    let sent = match evidence.map(|evidence| evidence.observation.as_ref()) {
        None => Sent::Nothing,
        Some(None) => Sent::Unnamed,
        Some(Some(edep_evidence::Observation::Base(version))) => Sent::Version(*version),
        Some(Some(edep_evidence::Observation::NoneThrough(looked))) => Sent::NoneThrough(*looked),
    };
    let version = observed(sent, cut).map_err(|flaw| invalid(match flaw {
        Flaw::NotSent => "The page carries no custody dependency",
        Flaw::Unnamed => "The custody dependency has no observation",
        Flaw::LookedShort => "The custody dependency was looked for only below the page's cut",
    }))?;
    if opening.is_some_and(|expected| Opening::SingleLog != expected) {
        return Err(invalid("The custody dependency disagrees with its cut opening"));
    }
    Ok(version.map(|version| (Opening::SingleLog, version)))
}

/// Opens the dependency of a refusal. A refusal may come before any cut was read, so one without a dependency says nothing.
pub fn admit_refused(
    evidence: Option<&EdepEvidence>, opening: Option<Opening>,
) -> Result<Option<(Opening, u64)>> {
    if evidence.is_none() { return Ok(None); }
    admit(evidence, opening, 0)
}

impl wire::Refusal {
    /// Admits the refusal's dependency evidence and all examined registry owners before use.
    pub fn admitted_edep(&self) -> Result<Option<(Opening, u64)>> {
        let observation = admit_refused(self.edep_evidence.as_ref(), None)?;
        for owner in &self.registry_owners {
            owner.admitted_edep()?;
        }
        Ok(observation)
    }
}

impl wire::refusal::RegistryOwnerEvidence {
    /// Admits the observation of a placed registry owner.
    pub fn admitted_edep(&self) -> Result<Option<(Opening, u64)>> {
        admit_refused(self.edep_evidence.as_ref(), Some(Opening::CriticalPlaced))
    }
}

macro_rules! admit_coordinate_evidence {
    ($($carrier:ty => |$reply:ident| $cut:expr),+ $(,)?) => {$(
        impl $carrier {
            /// Admits the dependency at the reported coordinate, whose opening is carried by the observation.
            pub fn admitted_edep(&self) -> Result<Option<(Opening, u64)>> {
                let $reply = self;
                admit(self.edep_evidence.as_ref(), None, $cut)
            }
        }
    )+};
}

admit_coordinate_evidence!(
    wire::WitnessInvalidated => |reply| position(reply.observed.as_ref()),
    wire::PlaceCensusReply => |reply| position(reply.cut.as_ref()),
    wire::PlanJoinOrderAnswer => |reply| position(reply.cut.as_ref()),
    wire::FamilyMemberPageReply => |reply| reply.ceiling,
    wire::OwnerCounterPage => |reply| position(reply.through.as_ref()),
);

/// The position that a reply's cut names, or 0 where it names none.
pub fn position(cut: Option<&wire::Cut>) -> u64 { cut.map_or(0, |cut| cut.position) }

/// Renders the version observed by the cut's authenticated runtime. The caller looked up to and including `looked`, so
/// `None` is an observation too, and the evidence is always present.
pub fn encode(
    dependency: Option<u64>, opening: Opening, looked: u64,
) -> Result<Option<EdepEvidence>> {
    use edep_evidence::Observation;

    if opening != Opening::SingleLog { return Err(unsupported_extension()); }
    let observation = dependency.map_or(Observation::NoneThrough(looked), Observation::Base);
    Ok(Some(EdepEvidence { observation: Some(observation) }))
}

/// Renders what a refused read had observed. A refusal that observed no version carries nothing.
pub fn encode_refused(dependency: Option<u64>, opening: Opening) -> Result<Option<EdepEvidence>> {
    if dependency.is_none() { return Ok(None); }
    encode(dependency, opening, 0)
}

/// A read's dependency-bearing footprints belong to its own opening and its own cut.
pub fn check_footprints(
    page: &crate::data::v1::ReadPage, opening: Option<Opening>,
) -> Result<()> {
    use crate::data::v1::answer::{Answer, section_page::Fragment};
    let cut = position(page.cut.as_ref());
    for answer in &page.answers {
        let footprint = match &answer.answer {
            Some(Answer::Rows(rows) | Answer::Ranked(rows)) => rows.footprint.as_ref(),
            Some(Answer::Nearest(rows)) => rows.footprint.as_ref(),
            Some(Answer::Fused(rows)) => {
                for component in &rows.components {
                    if let Some(footprint) = &component.footprint { admit(footprint.edep_evidence.as_ref(), opening, cut)?; }
                }
                rows.footprint.as_ref()
            }
            Some(Answer::Joined(joined)) => {
                for side in &joined.right {
                    if let Some(footprint) = &side.footprint { admit(footprint.edep_evidence.as_ref(), opening, cut)?; }
                }
                joined.left.as_ref().and_then(|left| left.footprint.as_ref())
            }
            Some(Answer::SectionPage(page)) => match &page.fragment {
                Some(Fragment::Rows(rows)) => rows.footprint.as_ref(),
                _ => None,
            },
            _ => None,
        };
        for footprint in footprint.into_iter().chain(answer.summary_footprint.as_ref()) {
            admit(footprint.edep_evidence.as_ref(), opening, cut)?;
        }
    }
    Ok(())
}

pub(super) fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(CERTIFICATE_INVALID, message)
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

        let base = encode(Some(0), Opening::SingleLog, 0).unwrap();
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
    fn zero_none_and_absence_are_three_answers_and_each_requires_its_cut_arm() {
        let zero = encode(Some(0), Opening::SingleLog, 7).unwrap().unwrap();
        let none = encode(None, Opening::SingleLog, 7).unwrap().unwrap();
        assert_eq!(zero.encode_to_vec(), [8, 0]);
        assert_eq!(none.encode_to_vec(), [24, 7]);
        assert_eq!(EdepEvidence::decode([24, 7].as_slice()).unwrap(), none);
        assert_eq!(admit(Some(&zero), Some(Opening::SingleLog), 7).unwrap(), Some((Opening::SingleLog, 0)));
        assert_eq!(admit(Some(&none), Some(Opening::SingleLog), 7).unwrap(), None);
        for (evidence, opening, cut) in [
            (None, Some(Opening::SingleLog), 0),
            (Some(&EdepEvidence::default()), None, 0),
            (Some(&none), Some(Opening::SingleLog), 8),
            (Some(&none), Some(Opening::CriticalPlaced), 7),
            (Some(&zero), Some(Opening::CriticalPlaced), 7),
        ] {
            assert_eq!(admit(evidence, opening, cut).unwrap_err().code, CERTIFICATE_INVALID);
        }
        for dependency in [None, Some(0)] {
            let refusal = encode(dependency, Opening::CriticalPlaced, 7).unwrap_err();
            assert_eq!(refusal.code, super::super::certificate::UNSUPPORTED_CUT_EXTENSION);
        }
    }

    #[test]
    fn a_refusal_without_a_dependency_says_nothing() {
        assert_eq!(encode_refused(None, Opening::SingleLog).unwrap(), None);
        assert_eq!(admit_refused(None, Some(Opening::SingleLog)).unwrap(), None);
        let zero = encode_refused(Some(0), Opening::SingleLog).unwrap();
        assert_eq!(admit_refused(zero.as_ref(), None).unwrap(), Some((Opening::SingleLog, 0)));
        assert_eq!(admit_refused(Some(&EdepEvidence::default()), None).unwrap_err().code, CERTIFICATE_INVALID);
    }

    #[test]
    fn a_footprint_without_a_dependency_refuses_its_page() {
        let page = |edep_evidence| wire::ReadPage {
            answers: vec![wire::Answer { summary_footprint: Some(wire::ReadFootprint { edep_evidence, ..Default::default() }), ..Default::default() }],
            ..Default::default()
        };
        assert!(check_footprints(&page(encode(None, Opening::SingleLog, 0).unwrap()), None).is_ok());
        assert_eq!(check_footprints(&page(None), None).unwrap_err().code, CERTIFICATE_INVALID);
    }
}
