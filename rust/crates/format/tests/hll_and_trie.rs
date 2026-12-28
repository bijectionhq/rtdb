use rtdb_storage_encoding::hll::Hll;

#[test]
fn an_estimate_stays_near_the_count_past_the_linear_range() {
    for values in [100u64, 5_000, 100_000] {
        let mut sketch = Hll::default();
        for value in 0..values {
            let mut mixed = value.wrapping_add(1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            sketch.insert_hash((mixed ^ (mixed >> 31)) as i32);
        }
        let estimate = sketch.estimate();
        assert!((estimate / values as f64 - 1.0).abs() < 0.15, "{estimate} for {values}");
    }
    let full = Hll::from_bytes(23i32.to_be_bytes().repeat(1024)).unwrap();
    assert!(full.estimate().is_finite() && full.estimate() > 4_294_967_296.0);
}

#[test]
fn a_register_above_the_rank_of_every_hash_is_damage() {
    for (registers, highest) in [(2usize, 32i32), (1024, 23), (1 << 20, 13)] {
        assert!(Hll::from_bytes(highest.to_be_bytes().repeat(registers)).is_ok());
        for register in [highest + 1, -1] {
            assert!(Hll::from_bytes(register.to_be_bytes().repeat(registers)).is_err(), "{register} in {registers}");
        }
    }
}

#[test]
fn hll_registers_use_big_endian_maxima_and_null_free_cardinality() {
    let mut left = Hll::default();
    assert_eq!(left.estimate(), 0.0);
    left.insert_hash(0);
    let mut right = Hll::default();
    right.insert_hash(1 << 22);
    let merged = left.combined(&right).unwrap();
    assert_eq!(&merged.as_bytes()[..8], &[0, 0, 0, 23, 0, 0, 0, 23]);
    assert!((merged.estimate() - 2.001955671862574).abs() < 1e-12);
    assert_eq!(rtdb_storage_encoding::hll::combine_hll_registers(left.as_bytes(), right.as_bytes()).unwrap(), rtdb_storage_encoding::hll::combine_hll_registers(right.as_bytes(), left.as_bytes()).unwrap());
    assert_eq!(merged.combined(&merged).unwrap(), merged);
    assert!(rtdb_storage_encoding::hll::combine_hll_registers(&[0; 4], &[0; 8]).is_err());
}
