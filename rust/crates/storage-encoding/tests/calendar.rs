use rtdb_storage_encoding::{calendar::{CivilDate as Date, CivilDateTime as DateTime, MAX_EPOCH_DAY, MIN_EPOCH_DAY, NANOS_PER_DAY}, zone::{FixedOffset, ZoneId, TZDB_SHA256, TZDB_VERSION}, instant_text::Instant};

#[test]
fn the_default_instant_is_the_unix_epoch() {
    assert_eq!(Instant::default(), Instant::parse_iso("1970-01-01T00:00:00Z").unwrap());
}

#[test]
fn instant_and_local_clocks_agree_on_fraction_width_and_leading_zeroes() {
    use rtdb_storage_encoding::calendar::parse_iso_local_time;

    for (suffix, nanos) in [("", 0), (".", 0), (".1", 100_000_000), (".000001", 1000), (".000000001", 1), (".999999999", 999_999_999)] {
        let clock = format!("00:00:00{suffix}");
        assert_eq!(parse_iso_local_time(&clock).unwrap(), nanos);
        assert_eq!(u64::from(Instant::parse_iso(&format!("1970-01-01T{clock}Z")).unwrap().nanos()), nanos);
    }
    for clock in ["00:00:00.1234567890", "00:00:00.1x", "00:00:00,1", "24:00:00.000000001", "23:58:60"] {
        assert!(parse_iso_local_time(clock).is_err());
        assert!(Instant::parse_iso(&format!("1970-01-01T{clock}Z")).is_err());
    }
    assert_eq!(Instant::parse_iso("1970-01-01T24:00:00.000Z").unwrap().seconds(), 86_400);
    assert_eq!(Instant::parse_iso("1970-01-01T23:59:60Z").unwrap().seconds(), 86_399);
    for date in ["-0000-01-01", "+1970-01-01", "1970-0a-01", "1970-01-+1"] {
        assert!(Instant::parse_iso(&format!("{date}T00:00:00Z")).is_err());
    }
}

#[test]
fn calendar_serde_uses_validated_iso_dates_and_retains_wide_admission_values() {
    let date = Date::from_ymd(280_000,2,29).unwrap();
    assert_eq!(serde_json::to_string(&date).unwrap(),"\"+280000-02-29\"");
    assert_eq!(serde_json::from_str::<Date>("\"+280000-02-29\"").unwrap(),date);
    assert!(serde_json::from_str::<Date>("\"+280001-02-29\"").is_err());
}

fn local(year: i32, month: u32, day: u32, hour: u64, minute: u64) -> DateTime {
    DateTime::new(Date::from_ymd(year, month, day).unwrap(), (hour * 3600 + minute * 60) * 1_000_000_000).unwrap()
}

#[test]
fn java_calendar_extrema_and_four_hundred_year_cycles() {
    assert_eq!(Date::from_ymd(-999_999_999, 1, 1).unwrap().epoch_day(), MIN_EPOCH_DAY);
    assert_eq!(Date::from_ymd(999_999_999, 12, 31).unwrap().epoch_day(), MAX_EPOCH_DAY);
    assert!(Date::from_epoch_day(MIN_EPOCH_DAY - 1).is_err());
    assert!(Date::from_epoch_day(MAX_EPOCH_DAY + 1).is_err());
    for year in [-999_999_999, -999_999_600, -400_000, -400, -1, 0, 1, 400, 300_000, 999_999_600, 999_999_999] {
        for month in 1..=12 {
            for day in [1, Date::month_length(year, month)] {
                let date = Date::from_ymd(year, month, day).unwrap();
                assert_eq!(Date::from_epoch_day(date.epoch_day()).unwrap().ymd(), (year, month, day));
                assert_eq!(Date::parse_iso(&date.to_string()).unwrap(), date);
            }
        }
    }
    assert_eq!(Date::from_ymd(300_000, 2, 29).unwrap().plus_months(12).unwrap().ymd(), (300_001, 2, 28));
    assert!(Date::from_ymd(300_100, 2, 29).is_err());
}

#[test]
fn every_day_of_400_years_follows_the_day_before() {
    let first = Date::from_ymd(1600, 3, 1).unwrap().epoch_day();
    let mut before = Date::from_epoch_day(first - 1).unwrap();
    for epoch_day in first..=first + 146_097 {
        let date = Date::from_epoch_day(epoch_day).unwrap();
        let (year, month, day) = before.ymd();
        let expected = match (month, day == Date::month_length(year, month)) {
            (12, true) => (year + 1, 1, 1),
            (_, true) => (year, month + 1, 1),
            _ => (year, month, day + 1),
        };
        assert_eq!(date.ymd(), expected);
        assert_eq!(Date::from_ymd(expected.0, expected.1, expected.2).unwrap(), date);
        assert_eq!(date.iso_day_of_week(), before.iso_day_of_week() % 7 + 1);
        before = date;
    }
}

/// The ends of ISO weeks lie in another year on some of 29 December to 3 January. (Unrun.)
#[test]
fn a_week_belongs_to_the_year_of_its_thursday() {
    for (year, month, day, week, day_of_year) in [
        (2018, 12, 29, 52, 363), (2018, 12, 31, 1, 365), (2016, 1, 3, 53, 3), (2020, 12, 31, 53, 366), (2021, 1, 1, 53, 1), (2021, 1, 3, 53, 3),
        (2021, 1, 4, 1, 4), (2022, 1, 1, 52, 1), (2022, 1, 2, 52, 2), (2022, 1, 3, 1, 3), (2024, 12, 29, 52, 364), (2024, 12, 30, 1, 365),
        (2024, 12, 31, 1, 366), (2025, 1, 1, 1, 1), (2026, 12, 31, 53, 365), (2027, 1, 1, 53, 1),
    ] {
        let date = Date::from_ymd(year, month, day).unwrap();
        assert_eq!((date.iso_week(), date.day_of_year()), (week, day_of_year), "{date}");
    }
    // The calendar ends on a Friday. Its last week belongs to its last year.
    for epoch_day in [MIN_EPOCH_DAY, MAX_EPOCH_DAY] {
        assert!((1..=53).contains(&Date::from_epoch_day(epoch_day).unwrap().iso_week()));
    }
}

#[test]
fn strict_extended_year_spelling_and_subsecond_epoch_flooring() {
    for text in ["0000-01-01", "-0001-01-01", "+300000-02-29", "-999999999-01-01", "+999999999-12-31"] {
        assert_eq!(Date::parse_iso(text).unwrap().to_string(), text);
    }
    for text in ["-0000-01-01", "+0001-01-01", "300000-01-01", "+1000000000-01-01", "2001-02-29"] { assert!(Date::parse_iso(text).is_err(), "{text}"); }
    let previous = DateTime::from_epoch_second(-1, 999_999_999).unwrap();
    assert_eq!(previous.date().to_string(), "1969-12-31");
    assert_eq!(previous.nano_of_day(), NANOS_PER_DAY - 1);
    assert_eq!(previous.epoch_nanos(), -1);
    let distant = local(300_000, 7, 1, 12, 0);
    assert_eq!(DateTime::from_epoch_second(distant.epoch_second(), distant.nano()).unwrap(), distant);
}

#[test]
fn pinned_tzdb_preserves_future_recurring_rules_and_pre_history_offset() {
    assert_eq!(TZDB_VERSION, "2026e");
    assert_eq!(TZDB_SHA256, "a02e3a23d67255782b11ab81070902235ab564080f0f65ffe2a989cdaa86fe89");
    for (zone, year, month, offset) in [
        ("Canada/Mountain", 2026, 1, -25200), ("Canada/Mountain", 2027, 1, -21600), ("Canada/Mountain", 2100, 1, -21600),
        ("Africa/Casablanca", 2026, 7, 3600), ("Africa/Casablanca", 2027, 1, 0), ("Africa/Casablanca", 2100, 7, 0),
        ("Africa/El_Aaiun", 2026, 7, 3600), ("Africa/El_Aaiun", 2027, 7, 0),
    ] {
        let zone = ZoneId::parse(zone).unwrap();
        assert_eq!(zone.offset_at(local(year, month, 1, 0, 0).epoch_second()).unwrap().seconds(), offset, "{zone:?} {year}-{month}");
    }
    let paris = ZoneId::parse("Europe/Paris").unwrap();
    for year in [2100, 2400, 300_000, 999_999_999] {
        assert_eq!(paris.offset_at(local(year, 7, 1, 0, 0).epoch_second()).unwrap().seconds(), 7200);
        assert_eq!(paris.offset_at(local(year, 1, 1, 0, 0).epoch_second()).unwrap().seconds(), 3600);
    }
    assert_eq!(paris.offset_at(local(-300_000, 1, 1, 0, 0).epoch_second()).unwrap().seconds(), 561);
}

#[test]
fn gaps_overlaps_and_skipped_days_follow_java_zone_resolution() {
    let paris = ZoneId::parse("Europe/Paris").unwrap();
    let gap = local(2024, 3, 31, 2, 30);
    let resolved = paris.resolve_local(gap, None).unwrap();
    assert_eq!(paris.local_datetime(resolved).unwrap(), local(2024, 3, 31, 3, 30));
    let overlap = local(2024, 10, 27, 2, 30);
    let early = paris.resolve_local(overlap, None).unwrap();
    let late = paris.resolve_local(overlap, Some(FixedOffset::from_seconds(3600).unwrap())).unwrap();
    assert_eq!(late.seconds() - early.seconds(), 3600);
    let apia = ZoneId::parse("Pacific/Apia").unwrap();
    let start = apia.start_of_day(Date::from_ymd(2011, 12, 30).unwrap()).unwrap();
    assert_eq!(apia.local_datetime(Instant::new(start, 0).unwrap()).unwrap(), local(2011, 12, 31, 0, 0));
    let kathmandu = ZoneId::parse("Asia/Kathmandu").unwrap();
    let start = kathmandu.start_of_day(Date::from_ymd(1986, 1, 1).unwrap()).unwrap();
    assert_eq!(kathmandu.local_datetime(Instant::new(start, 0).unwrap()).unwrap(), local(1986, 1, 1, 0, 15));
}

#[test]
fn fixed_offsets_preserve_seconds_and_normalized_prefix_identity() {
    for (input, normalized, seconds) in [("+1", "+01:00", 3600), ("-013045", "-01:30:45", -5445), ("GMT+013045", "GMT+01:30:45", 5445), ("UTC-00", "UTC", 0), ("UT+18", "UT+18:00", 64800)] {
        let zone = ZoneId::parse(input).unwrap();
        assert_eq!(zone.to_string(), normalized);
        assert_eq!(zone.offset_at(i64::MAX).unwrap().seconds(), seconds);
    }
    for text in ["+18:00:01", "-19", "Europe/paris", "UTC+1:00", "PST"] { assert!(ZoneId::parse(text).is_err(), "{text}"); }
}

#[test]
fn timezone_errors_distinguish_unknown_regions_invalid_names_and_bad_offsets() {
    for (input, message) in [
        ("NotRealRegion", "Unknown time-zone ID: NotRealRegion"),
        ("Not Real Region", "Invalid ID for region-based ZoneId, invalid format: Not Real Region"),
        ("A", "Invalid ID for ZoneOffset, invalid format: A"),
        ("", "Invalid ID for ZoneOffset, invalid format: "),
        ("+A", "Invalid ID for ZoneOffset, non numeric characters found: +0A"),
        ("+12x30", "Invalid ID for ZoneOffset, colon not found when expected: +12x30"),
        ("-19", "Zone offset hours not in valid range: value -19 is not in the range -18 to 18"),
        ("+01:99", "Zone offset minutes not in valid range: value 99 is not in the range -59 to 59"),
        ("+18:00:01", "Zone offset not in valid range: -18:00 to +18:00"),
        ("UTC+19:00", "Invalid ID for offset-based ZoneId: UTC+19:00"),
    ] {
        let error = ZoneId::parse(input).unwrap_err();
        assert_eq!(error.code, rtdb_value::errors::INVALID_TIMEZONE);
        assert_eq!(error.message.as_deref(), Some(message));
    }
}
