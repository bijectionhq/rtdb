use super::delivery;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_quiet_suffix_stops_only_for_an_omission_in_the_common_window() {
        assert_eq!(delivery::coverage_end(7, Some(7), 3), 3);
        assert_eq!(delivery::coverage_end(7, Some(8), 3), 7);
        assert_eq!(delivery::coverage_end(7, None, 3), 7);
        assert_eq!(delivery::ceiling(5, None, 4), None);
        assert_eq!(delivery::ceiling(5, Some(9), 5), Some(5));
        assert_eq!(delivery::ceiling(0, Some(0), u64::MAX), Some(0));
    }
}
