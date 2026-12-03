use super::*;

fn random(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut value = *state;
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[test]
#[ignore = "selected by the deterministic simulation campaign"]
fn seeded_checkpoint_envelopes() {
    let parse = |name, default| {
        std::env::var(name)
            .map(|value| value.parse::<u64>().unwrap())
            .unwrap_or(default)
    };
    let first = parse("DST_FUZZ_FIRST", 0);
    let count = parse("DST_FUZZ_COUNT", 128);
    assert!(count > 0);
    let mut accepted = 0;
    let mut refused = 0;
    for seed in first..first.checked_add(count).unwrap() {
        let mut state = seed;
        let mut name = || kernel::ObjectName {
            incarnation: kernel::Incarnation(std::array::from_fn(|_| random(&mut state) as u8)),
            seq: random(&mut state),
        };
        let inputs = (0..seed % 4).map(|_| name()).collect::<Vec<_>>();
        let outputs: Vec<_> = (0..seed % 3).map(|_| kernel::ObjectRef { name: name(), digest: [seed as u8; 32] }).collect();
        let files = outputs.iter().enumerate().map(|(index, object)| {
            let level = (seed + index as u64) % 3;
            let recency = (level > 0 && seed % 2 == 1).then(|| rtdb_types::CivilDate::from_epoch_day((seed % 30_000) as i64).unwrap());
            let part = (0..level).map(|depth| ((seed >> depth) % 4) as u8).collect();
            let key = crate::keys::TrieKey::new(level as i64, recency, part, kernel::Pos(seed % 1024)).unwrap();
            crate::log::proto::publication::File {
                data: Some(crate::log::proto::publication::PhysicalObject { sealed: None,
                    name: Some(object.name.into()), sha256: Some(object.digest.to_vec()), length: Some(seed), version: None,
                }),
                trie_key: Some(key.to_string()),
                ..Default::default()
            }
        }).collect();
        let lower = seed % 1024;
        let publish = Record::publish(&kernel::Publication {
            table: rtdb_types::TableRef::new("public", format!("t{}", seed % 7)),
            base: kernel::Pos(lower),
            tail: (seed % 2 == 0).then_some((kernel::Pos(lower), kernel::Pos(lower + 1 + seed % 64))),
            inputs: inputs.clone(),
            outputs,
            drop_markers_below: (seed % 5 == 0).then_some(kernel::Pos(lower / 2)),
            absorbs_erase: (seed % 3 == 0).then_some(kernel::Pos(lower)), horizon: None,
        }, files).unwrap();
        let announce = Record::Announce(kernel::Announce {
            through: kernel::Pos(seed | 1),
            root: std::array::from_fn(|_| random(&mut state) as u8),
            codec: seed % 4,
            keys: (0..seed % 3)
                .map(|generation| kernel::KeyName { domain: kernel::Incarnation([7; 32]), generation })
                .collect(),
            chain: std::array::from_fn(|_| random(&mut state) as u8),
            fold: std::array::from_fn(|_| random(&mut state) as u8),
            t_through: rtdb_types::Timestamp(random(&mut state) as i64),
        });
        let removed = Record::Removed { names: inputs };
        for record in [publish, announce, removed] {
            let encoded = record.encode().unwrap();
            assert_eq!(Record::decode(&encoded).unwrap(), record, "seed {seed}");
            for end in 0..RECORD_HEADER.len() {
                assert!(
                    Record::decode(&encoded[..end]).is_err(),
                    "seed {seed} accepted a truncated record header"
                );
            }
            for _ in 0..8 {
                let mut mutated = encoded.clone();
                let at = (random(&mut state) % mutated.len() as u64) as usize;
                mutated[at] ^= 1 << (random(&mut state) % 8);
                match Record::decode(&mutated) {
                    Ok(recovered) => {
                        let canonical = recovered.encode().unwrap();
                        assert_eq!(
                            Record::decode(&canonical).unwrap(),
                            recovered,
                            "seed {seed} record at {at}"
                        );
                        accepted += 1;
                    }
                    Err(_) => refused += 1,
                }
            }
        }
    }
    println!(
        "DST_RESULT {}",
        serde_json::json!({
            "schema_version": 1, "suite": "rtdb-checkpoint-fuzz", "status": "passed",
            "seed_first": first, "seed_count": count,
            "decoded_mutations": accepted, "refused_mutations": refused,
            "execution_scope": "checkpoint_envelope_fuzz",
        })
    );
}
