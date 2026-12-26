//! Evidence of a keyed enrollment at one deadline root.

use rtdb_index::read_token::{DerivedReadToken, TokenPayload};
use rtdb_value::{codec::{image, read_image}, coord::{TimedCut, Version}, error::{Anomaly, Result}, hash::Digest};
use uuid::Uuid;

use crate::changes::lanes::{LaneCount, Layout};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod visibility;

pub struct LayoutRead {
    pub cut: TimedCut,
    pub layout: Layout,
    pub witness: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct LayoutWitness {
    pub incarnation: u64,
    pub observed: Version,
    pub principal: Digest,
    pub id: Uuid,
    pub layout: Layout,
}

pub struct LayoutToken;

impl TokenPayload for LayoutToken {
    const PURPOSE: &'static str = "rtdb.read/reaction-layout/v1";
    const MAX_BYTES: usize = 76;

    fn invalid() -> Anomaly { DerivedReadToken::invalid() }
}

impl LayoutWitness {
    pub fn encode(&self) -> Vec<u8> {
        image(&stored::Witness {
            incarnation: self.incarnation,
            observed: self.observed.0,
            principal: self.principal,
            id: self.id.into_bytes(),
            generation: self.layout.generation.0,
            count: self.layout.count.get(),
        })
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let stored::Witness { incarnation, observed, principal, id, generation, count } =
            read_image(bytes).map_err(|_| LayoutToken::invalid())?;
        let (observed, id, generation) = (Version(observed), Uuid::from_bytes(id), Version(generation));
        let count = LaneCount::try_from(count).map_err(|_| LayoutToken::invalid())?;
        if !visibility::visible_layout(id.as_u128(), generation.0, observed.0) {
            return Err(LayoutToken::invalid());
        }
        Ok(Self { incarnation, observed, principal, id, layout: Layout { generation, count } })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_layout_witness_has_one_form_and_every_other_is_refused() {
        let count = LaneCount::try_from(2_u32).ok().unwrap();
        let witness = LayoutWitness {
            incarnation: 1, observed: Version(9), principal: [3; 32], id: Uuid::from_u128(4),
            layout: Layout { generation: Version(5), count },
        };
        let bytes = witness.encode();
        assert_eq!(bytes, [
            &1_u64.to_be_bytes()[..], &9_u64.to_be_bytes(), &[3; 32], &4_u128.to_be_bytes(), &5_u64.to_be_bytes(), &2_u32.to_be_bytes(),
        ].concat());
        assert_eq!(bytes.len(), LayoutToken::MAX_BYTES);
        assert_eq!(LayoutWitness::decode(&bytes).unwrap().encode(), bytes);
        for end in 0..bytes.len() { assert!(LayoutWitness::decode(&bytes[..end]).is_err(), "{end}"); }
        assert!(LayoutWitness::decode(&[&bytes[..], &[0]].concat()).is_err());
        let exact = LayoutWitness { layout: Layout { generation: Version(9), count }, ..witness.clone() };
        assert_eq!(LayoutWitness::decode(&exact.encode()).unwrap().layout.generation, witness.observed);
        let last = LayoutWitness { observed: Version(u64::MAX), ..exact };
        assert_eq!(LayoutWitness::decode(&last.encode()).unwrap().layout.generation, witness.observed);
        let unnamed = LayoutWitness { id: Uuid::nil(), ..witness.clone() };
        assert!(LayoutWitness::decode(&unnamed.encode()).is_err());
        let zero = LayoutWitness { layout: Layout { generation: Version(0), count }, ..witness.clone() };
        assert!(LayoutWitness::decode(&zero.encode()).is_err());
        let mut bad_count = bytes.clone();
        *bad_count.last_mut().unwrap() = 3;
        assert!(LayoutWitness::decode(&bad_count).is_err());
        let later = LayoutWitness { layout: Layout { generation: Version(10), count }, ..witness };
        assert!(LayoutWitness::decode(&later.encode()).is_err(), "a layout is not newer than the read");
    }
}
