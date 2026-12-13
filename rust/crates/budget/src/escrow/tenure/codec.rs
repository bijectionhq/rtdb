use std::num::NonZeroU64;

use prost::Message;

use super::{AccountId, Accounts, Block, BlockKey, Charge, ChargeState, FenceOwner, HoldGrant, Reservation};

const EMPTY: &[u8] = &[4];
const REVISION: u8 = 5;

#[derive(Clone, PartialEq, Message)]
struct ExternalEscrowBlock {
    #[prost(uint64, optional, tag = "1")]
    remaining: Option<u64>,
    #[prost(message, optional, tag = "2")]
    hold_grant: Option<WireHoldGrant>,
}

#[derive(Clone, PartialEq, Message)]
struct WireHoldGrant {
    #[prost(bytes, tag = "1")]
    block: Vec<u8>,
    #[prost(bytes, tag = "2")]
    holder: Vec<u8>,
    #[prost(bytes, tag = "3")]
    fence_claim: Vec<u8>,
    #[prost(bytes, tag = "4")]
    incarnation: Vec<u8>,
}

// These two messages use the same field layout as rtdb.tx.FenceClaim and its FenceId.
#[derive(Clone, PartialEq, Message)]
struct WireFenceClaim {
    #[prost(message, optional, tag = "1")]
    fence: Option<WireFenceId>,
    #[prost(uint64, tag = "2")]
    value: u64,
}

#[derive(Clone, PartialEq, Message)]
struct WireFenceId {
    #[prost(bytes, optional, tag = "1")]
    namespace: Option<Vec<u8>>,
    #[prost(bytes, optional, tag = "2")]
    key: Option<Vec<u8>>,
}

impl FenceOwner {
    fn claim_bytes(self) -> Vec<u8> {
        WireFenceClaim {
            fence: Some(WireFenceId { namespace: Some(self.namespace.to_vec()), key: Some(self.fence.to_vec()) }),
            value: self.generation.get(),
        }.encode_to_vec()
    }
}

impl BlockKey {
    fn write_key(&self, out: &mut Vec<u8>) {
        put_bytes(out, &self.bound);
        out.extend(self.declaration_generation.get().to_be_bytes());
        out.extend(self.account.issuer);
        out.extend(self.account.account);
        out.extend(self.owner.namespace);
        out.extend(self.owner.fence);
        out.extend(self.owner.generation.get().to_be_bytes());
        out.extend(self.owner.incarnation);
    }

    fn from_key(input: &mut &[u8]) -> Option<Self> {
        let bound = take_bytes(input)?.to_vec();
        let declaration_generation = NonZeroU64::new(take_u64(input)?)?;
        let account = AccountId { issuer: take(input)?, account: take(input)? };
        let namespace = take(input)?;
        let fence = take(input)?;
        let generation = NonZeroU64::new(take_u64(input)?)?;
        let incarnation = take(input)?;
        if bound.is_empty() || account.issuer != namespace { return None; }
        Some(Self { bound, declaration_generation, account, owner: FenceOwner { namespace, fence, generation, incarnation } })
    }

    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.write_key(&mut bytes);
        bytes
    }

    pub fn from_canonical_bytes(mut bytes: &[u8]) -> Option<Self> {
        let key = Self::from_key(&mut bytes)?;
        bytes.is_empty().then_some(key)
    }
}

impl Accounts {
    pub fn encode(&self) -> Vec<u8> {
        if self.is_empty() { return EMPTY.to_vec(); }
        let mut bytes = vec![REVISION];
        bytes.extend(self.abandoned_spent.to_be_bytes());
        bytes.extend((self.blocks.len() as u64).to_be_bytes());
        for block in self.blocks.values() {
            let grant = &block.grant;
            ExternalEscrowBlock {
                remaining: Some(block.remaining),
                hold_grant: Some(WireHoldGrant {
                    block: grant.block.canonical_bytes(),
                    holder: grant.holder.to_vec(),
                    fence_claim: grant.block.owner.claim_bytes(),
                    incarnation: grant.block.owner.incarnation.to_vec(),
                }),
            }.encode_length_delimited(&mut bytes).expect("a Vec can grow");
        }
        for ((key, reservation), charge) in &self.charges {
            key.write_key(&mut bytes);
            bytes.extend(reservation);
            bytes.extend(charge.holder);
            bytes.extend(charge.units.to_be_bytes());
            match charge.state {
                ChargeState::Held => bytes.push(0),
                ChargeState::Released { at } => {
                    bytes.push(1);
                    bytes.extend(at.to_be_bytes());
                }
                ChargeState::Abandoned { at } => {
                    bytes.push(2);
                    bytes.extend(at.to_be_bytes());
                }
            }
            match charge.reservation {
                Some(linked) => {
                    bytes.push(1);
                    bytes.extend(linked.created_at.to_be_bytes());
                    bytes.extend(linked.deadline.to_be_bytes());
                    bytes.extend(linked.installation_bound);
                }
                None => bytes.push(0),
            }
        }
        bytes
    }

    pub fn decode(encoded: &[u8]) -> Option<Self> {
        if encoded == EMPTY { return Some(Self::default()); }
        let (&REVISION, mut bytes) = encoded.split_first()? else { return None };
        let abandoned_spent = take_u64(&mut bytes)?;
        let block_count = take_u64(&mut bytes)?;
        let mut accounts = Self { abandoned_spent, ..Self::default() };
        for _ in 0..block_count {
            let wire = ExternalEscrowBlock::decode_length_delimited(&mut bytes).ok()?;
            let grant = wire.hold_grant?;
            let mut raw = grant.block.as_slice();
            let block = BlockKey::from_key(&mut raw)?;
            if !raw.is_empty() || block.owner.claim_bytes() != grant.fence_claim
                || block.owner.incarnation.as_slice() != grant.incarnation
            {
                return None;
            }
            if accounts.blocks.insert(block.clone(), Block {
                remaining: wire.remaining?,
                grant: HoldGrant { block, holder: grant.holder.try_into().ok()? },
            }).is_some() { return None; }
        }
        let mut abandoned = 0u64;
        while !bytes.is_empty() {
            let key = BlockKey::from_key(&mut bytes)?;
            let address = take(&mut bytes)?;
            let holder = take(&mut bytes)?;
            let units = take_u64(&mut bytes)?;
            let state = match take(&mut bytes)? {
                [0] => ChargeState::Held,
                [1] => ChargeState::Released { at: take_i64(&mut bytes)? },
                [2] => {
                    abandoned = abandoned.checked_add(units)?;
                    ChargeState::Abandoned { at: take_i64(&mut bytes)? }
                }
                _ => return None,
            };
            let reservation = match take(&mut bytes)? {
                [0] => None,
                [1] if !matches!(state, ChargeState::Abandoned { .. }) => {
                    let created_at = take_i64(&mut bytes)?;
                    let deadline = take_i64(&mut bytes)?;
                    if deadline <= created_at { return None; }
                    Some(Reservation { address, created_at, deadline, installation_bound: take(&mut bytes)? })
                }
                _ => return None,
            };
            if units == 0 || accounts.charges.insert((key, address), Charge { holder, units, state, reservation }).is_some() {
                return None;
            }
        }
        if abandoned > accounts.abandoned_spent || accounts.encode() != encoded { return None; }
        accounts.granted()?;
        Some(accounts)
    }
}

fn put_bytes(out: &mut Vec<u8>, value: &[u8]) {
    out.extend((value.len() as u64).to_be_bytes());
    out.extend(value);
}

fn take_bytes<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = usize::try_from(take_u64(input)?).ok()?;
    let (value, rest) = input.split_at_checked(len)?;
    *input = rest;
    Some(value)
}

fn take<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    let (value, rest) = input.split_first_chunk()?;
    *input = rest;
    Some(*value)
}

fn take_u64(input: &mut &[u8]) -> Option<u64> { take(input).map(u64::from_be_bytes) }

fn take_i64(input: &mut &[u8]) -> Option<i64> { take(input).map(i64::from_be_bytes) }
