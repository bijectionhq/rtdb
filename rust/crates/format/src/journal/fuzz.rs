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
        let mut object = |kind| ObjectId {
            database: Uuid::from_u128(u128::from(random(&mut state))),
            kind,
            epoch: random(&mut state) | 1,
            seq: random(&mut state) | 1,
            digest: std::array::from_fn(|_| random(&mut state) as u8),
        };
        let manifest_object = object(ObjectKind::Manifest);
        let checkpoint = Record::Checkpoint(Checkpoint {
            manifest: manifest_object,
            through: seed | 1,
            key_generation: 1 + seed % 256,
            restore: seed % 2 == 0,
            recovery_operation: (seed % 4 == 2).then(|| Uuid::from_u128(seed as u128)),
        });
        let file = object(ObjectKind::File);
        let pins = if seed % 3 == 0 {
            vec![Pin {
                id: Uuid::from_u128(u128::from(random(&mut state))),
                manifest: manifest_object,
                until: (seed % 2 == 0).then_some((random(&mut state) & 0x7fff_ffff) as i64),
            }]
        } else {
            Vec::new()
        };
        let store_holds = if seed % 2 == 0 {
            vec![OrderedStoreHold {
                basis: Basis::new(
                    std::array::from_fn(|_| random(&mut state) as u8),
                    (random(&mut state) % 1024) + 1,
                ),
                id: std::array::from_fn(|_| random(&mut state) as u8),
                reader: std::array::from_fn(|_| random(&mut state) as u8),
                expires_at_micros: (random(&mut state) & 0x7fff_ffff) as i64,
                change_history: seed % 4 == 0,
                watch_turn: (seed % 4 == 2).then(|| OrderedStoreWatchTurn {
                    receipt: std::array::from_fn(|_| random(&mut state) as u8),
                    receiver: StoreWatchReceiver {
                        session: std::array::from_fn(|_| random(&mut state) as u8),
                        drain_key: std::array::from_fn(|_| random(&mut state) as u8),
                    },
                }),
            }]
        } else {
            Vec::new()
        };
        let journal_holds = if seed % 5 == 0 {
            vec![Hold {
                id: std::array::from_fn(|_| random(&mut state) as u8),
                from: (random(&mut state) % 1024) + 1,
                until: (seed % 2 == 1).then_some((random(&mut state) & 0x7fff_ffff) as i64),
            }]
        } else {
            Vec::new()
        };
        let closure = Manifest {
            files: vec![file],
            sql: (seed % 2 == 1).then_some(SqlCheckpointFiles {
                state: file,
                runs: file,
            }),
            recovery_base: (seed % 3 == 0).then_some(RecoveryBase {
                object: file,
                replay: vec![42],
            }),
            pins,
            store_holds,
            journal_holds,
            payload: (0..seed % 512).map(|_| random(&mut state) as u8).collect(),
        };
        let announce = checkpoint.encode().unwrap();
        let image = closure.encode().unwrap();
        assert_eq!(Record::decode(&announce).unwrap(), checkpoint, "seed {seed}");
        assert_eq!(Manifest::decode(&image).unwrap(), closure, "seed {seed}");
        assert!(
            Manifest::decode(&announce).is_err() && Record::decode(&image).is_err(),
            "seed {seed} mixed envelope kinds"
        );
        for end in 0..RECORD_HEADER.len() {
            assert!(
                Record::decode(&announce[..end]).is_err(),
                "seed {seed} accepted a truncated record header"
            );
        }
        for end in 0..MANIFEST_HEADER.len() {
            assert!(
                Manifest::decode(&image[..end]).is_err(),
                "seed {seed} accepted a truncated manifest header"
            );
        }
        for _ in 0..16 {
            let mut mutated = image.clone();
            let at = (random(&mut state) % mutated.len() as u64) as usize;
            mutated[at] ^= 1 << (random(&mut state) % 8);
            match Manifest::decode(&mutated) {
                Ok(recovered) => {
                    let canonical = recovered.encode().unwrap();
                    assert_eq!(
                        Manifest::decode(&canonical).unwrap(),
                        recovered,
                        "seed {seed} manifest at {at}"
                    );
                    accepted += 1;
                }
                Err(_) => refused += 1,
            }
        }
        for _ in 0..8 {
            let mut mutated = announce.clone();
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
        let wrong_kind = Manifest {
            files: vec![manifest_object],
            ..closure
        };
        assert!(
            wrong_kind.encode().is_err(),
            "seed {seed} accepted a manifest as a data file"
        );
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
