use rtdb_format::hll::Hll;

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
    assert_eq!(rtdb_format::catalog::entry::combine_hll_registers(left.as_bytes(), right.as_bytes()).unwrap(), rtdb_format::catalog::entry::combine_hll_registers(right.as_bytes(), left.as_bytes()).unwrap());
    assert_eq!(merged.combined(&merged).unwrap(), merged);
    assert!(rtdb_format::catalog::entry::combine_hll_registers(&[0; 4], &[0; 8]).is_err());
}
