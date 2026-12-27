use rtdb_scalar::ordered_hex::{Hex16, parse_u64_hex16};

#[test]
fn catalog_and_erase_claim_sequences_use_exactly_sixteen_lowercase_digits() {
    for number in [0, 9, 10, 15, 16, 0x0123_4567_89ab_cdef, 1 << 63, u64::MAX] {
        let written = Hex16(number).to_string();
        assert_eq!(written, format!("{number:016x}"));
        assert_eq!(parse_u64_hex16(&written), Some(number));
        for end in 0..16 {
            assert_eq!(parse_u64_hex16(&written[..end]), None);
        }
        assert_eq!(parse_u64_hex16(&format!("{written}0")), None);
        assert_eq!(parse_u64_hex16(&format!("{written}-{}", "0".repeat(64))), None);
    }
    for wrong in ["000000000000000A", "+000000000000000", "0000000000000％", "000000000000000g"] {
        assert_eq!(parse_u64_hex16(wrong), None);
    }
}
