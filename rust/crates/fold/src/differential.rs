use std::{collections::BTreeMap, fmt::Write};

use rtdb_types::{
    Timestamp,
    kernel::{
        Announce, Batch, Coord, Entry, Framed, Header, Incarnation, KeyName, Pos, RetryKey, Src,
        StoredEntry,
    },
};
use serde_json::Value;

use crate::{
    codec::Decoded,
    cursor::Cursor,
    cursor_decision::{Decision, classify},
    digest::{CatalogMetadata, sigma_fields, stored_frame_digest},
    history::{Delivery, Folded, Machine, step},
    install::{
        Candidate, CandidateSummary, Evidence, EvidenceKind, ImageHeader, Refusal, admit, capture,
        install, verify_cut,
    },
    intake::Watermarks,
};

fn cursor_verdict(decision: Decision) -> &'static str {
    match decision {
        Decision::Apply => "apply",
        Decision::Skip => "skip",
        Decision::Gap => "gap",
        Decision::Regressed => "regressed",
    }
}

fn install_verdict(error: Refusal) -> &'static str {
    match error {
        Refusal::Unverified => "unverified",
        Refusal::Unannounced => "unannounced",
        Refusal::IncarnationMismatch => "incarnation-mismatch",
        Refusal::RootMismatch => "root-mismatch",
        Refusal::CodecUnsupported => "codec-unsupported",
        Refusal::HeaderMismatch => "header-mismatch",
        Refusal::FoldMismatch => "fold-mismatch",
        Refusal::Regressed => "regressed",
        Refusal::Trimmed => "trimmed",
        Refusal::InexactSuffix => "inexact-suffix",
        Refusal::InvalidWindow => "invalid-window",
        Refusal::ReusedIncarnation => "reused-incarnation",
        Refusal::InvalidLineage => "invalid-lineage",
    }
}

fn key(generation: u64) -> KeyName {
    KeyName {
        domain: Incarnation([0; 32]),
        generation,
    }
}

fn sigma_encoding(through: u64, variant: u64) -> String {
    let mut receipts = BTreeMap::new();
    let (source, time) = if variant % 2 == 0 {
        receipts.insert(
            RetryKey {
                principal: "tenant".into(),
                key: "request".into(),
            },
            [19; 32],
        );
        (Src::Source, through as i64)
    } else {
        (Src::External("pg".into()), -(through as i64 + 1))
    };
    let intake = Watermarks::from_checkpoint(BTreeMap::from([(
        source,
        Coord {
            t: Timestamp(time),
            ord: variant,
        },
    )]));
    let mut armed = BTreeMap::new();
    if variant >= 5 {
        armed.insert(
            KeyName {
                domain: Incarnation([27; 32]),
                generation: through,
            },
            [29; 32],
        );
    }
    let metadata = CatalogMetadata {
        catalog: [variant as u8; 32],
        receipts: &receipts,
        intake: &intake,
        history_floor: Pos(through),
        armed: &armed,
    };
    let mut bytes = String::new();
    sigma_fields(&metadata, |chunk| {
        for byte in chunk {
            write!(&mut bytes, "{byte:02x}").unwrap();
        }
    });
    bytes
}

struct Sum(u64);

impl Machine for Sum {
    type Value = ();
    type Prepared = ();
    type Retry = ();
    type Invalid = ();

    fn prepare(&self, _: &Batch<()>) -> Result<(), ()> {
        Ok(())
    }

    fn apply(self, position: Pos, _: ()) -> Result<Self, ()> {
        Ok(Self(self.0 + position.0))
    }
}

fn next(cursor: &Cursor, entry: Entry<()>) -> Delivery<()> {
    let at = cursor.cut() + 1;
    Delivery::Admitted(Framed {
        at: Pos(at),
        header: Header {
            prev: cursor.chain(),
            replay_from: cursor.replay_from().map(Pos),
        },
        stored: StoredEntry {
            entry,
            digest: stored_frame_digest(&at.to_be_bytes()),
        },
    })
}

fn next_batch(cursor: &Cursor) -> Delivery<()> {
    next(
        cursor,
        Entry::Batch(Batch {
            t: Timestamp(cursor.cut() as i64),
            ops: vec![],
            key: None,
            intake: None,
        }),
    )
}

fn install_sum(through: u64, tail: u64) -> u64 {
    let incarnation = Incarnation([11; 32]);
    let mut folded = Folded::start(incarnation, Sum(0));
    for _ in 0..through {
        let delivery = next_batch(folded.cursor());
        folded = step(folded, &delivery).ok().unwrap().0;
    }
    let base = capture(folded.cursor()).into_anchor();
    let announcement = Announce {
        through: Pos(through),
        root: [21; 32],
        codec: 4,
        keys: vec![],
        chain: base.chain,
        fold: [23; 32],
    };
    let mut cursor = folded.cursor().clone();
    let mut suffix = Vec::new();
    let announce = next(&cursor, Entry::Announce(announcement));
    announce.advance(&mut cursor);
    suffix.push(announce);
    for _ in 1..tail {
        let delivery = next_batch(&cursor);
        delivery.advance(&mut cursor);
        suffix.push(delivery);
    }
    let target = through + tail;
    let candidate = Candidate {
        evidence: Some(Evidence {
            kind: EvidenceKind::Restart,
            incarnation,
            floor: through + 1,
            head: target,
        }),
        announce_at: through + 1,
        announced: ImageHeader {
            incarnation,
            through,
            chain: base.chain,
            root: [21; 32],
            codec: 4,
            keys: &[],
            fold: [23; 32],
        },
        current_codec: 5,
        target,
        target_chain: cursor.chain(),
        suffix,
    };
    let decoded = Decoded {
        capture: base,
        machine: Sum(folded.machine().0),
        intake: Watermarks::default(),
        version: 4,
        keys: vec![],
        root: [21; 32],
        fold: [23; 32],
    };
    install(verify_cut(candidate, decoded).unwrap())
        .unwrap()
        .machine()
        .0
}

#[test]
fn differential_fold_and_install_agree_with_the_lean_oracle() {
    let traces: Vec<Value> =
        serde_json::from_str(include_str!("../tests/fixtures/fold.json")).unwrap();
    assert_eq!(traces.len(), 4096);
    for (seed, trace) in traces.iter().enumerate() {
        let nat = |name| trace[name].as_u64().unwrap();
        let decision = classify(
            nat("cut"),
            nat("at"),
            trace["extends"].as_bool().unwrap(),
            trace["overlap"].as_bool(),
        );
        assert_eq!(
            cursor_verdict(decision),
            trace["decision"].as_str().unwrap(),
            "seed {seed}"
        );

        let through = nat("through");
        let variant = nat("variant");
        assert_eq!(
            sigma_encoding(through, variant),
            trace["sigma"].as_str().unwrap(),
            "seed {seed}"
        );
        assert_eq!(
            install_sum(through, variant % 4 + 1),
            nat("installed"),
            "seed {seed}"
        );
        let head = through + 5;
        let incarnation = Incarnation([7; 32]);
        let keys = [key(12), key(14)];
        let alternate_keys = [key(12), key(13)];
        let announced = ImageHeader {
            incarnation,
            through,
            chain: [8; 32],
            root: [9; 32],
            codec: 4,
            keys: &keys,
            fold: [15; 32],
        };
        let decoded = ImageHeader {
            keys: if variant == 5 { &alternate_keys } else { &keys },
            root: if variant == 3 {
                [10; 32]
            } else {
                announced.root
            },
            fold: if variant == 6 {
                [14; 32]
            } else {
                announced.fold
            },
            incarnation: if variant == 2 {
                Incarnation([8; 32])
            } else {
                incarnation
            },
            ..announced
        };
        let floor = if variant == 8 {
            through + 2
        } else {
            through.max(1)
        };
        let target = match variant {
            7 => head + 1,
            10 => through,
            _ => head,
        };
        let candidate = CandidateSummary {
            evidence: (variant != 0).then_some(Evidence {
                kind: EvidenceKind::Restart,
                incarnation,
                floor,
                head,
            }),
            announce_at: if variant == 1 { head + 1 } else { through + 2 },
            announced: &announced,
            decoded: &decoded,
            current_codec: if variant == 4 { 6 } else { 5 },
            target,
            suffix: (variant != 10).then_some((through + if variant == 9 { 2 } else { 1 }, target)),
        };
        let actual = admit(&candidate).map_or_else(install_verdict, |_| "admit");
        assert_eq!(actual, trace["admission"].as_str().unwrap(), "seed {seed}");
    }
}
