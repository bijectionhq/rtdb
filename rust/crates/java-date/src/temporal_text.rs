use rtdb_value::{error::{Anomaly, Result}, calendar::CivilDate, logical::TimeUnit, zone::ZoneId};

pub fn nanos(value: i64, unit: TimeUnit) -> i128 { i128::from(value) * (1_000_000_000 / i128::from(unit.units_per_second())) }

pub fn timestamp(nanos: i128, zone: Option<&str>) -> Result<String> {
    let (offset, suffix) = if let Some(zone) = zone {
        let zone = ZoneId::parse(zone)?;
        let normalized = zone.to_string();
        let offset = zone.offset_at(i64::try_from(nanos.div_euclid(1_000_000_000)).map_err(|_| overflow())?)?.seconds();
        let absolute = offset.abs();
        let mut suffix = if offset == 0 { "Z".into() } else { format!("{}{:02}:{:02}{}", if offset < 0 { '-' } else { '+' }, absolute / 3600, absolute / 60 % 60, if absolute % 60 == 0 { String::new() } else { format!(":{:02}", absolute % 60) }) };
        if normalized != "Z" && !normalized.starts_with(['+', '-']) { suffix.push('['); suffix.push_str(&normalized); suffix.push(']'); }
        (offset, suffix)
    } else { (0, String::new()) };
    let local = nanos + i128::from(offset) * 1_000_000_000;
    Ok(format!("{}T{}{}", date(i64::try_from(local.div_euclid(86_400_000_000_000)).map_err(|_| overflow())?)?, time(local.rem_euclid(86_400_000_000_000))?, suffix))
}
pub fn time(nanos: i128) -> Result<String> {
    if !(0..86_400_000_000_000).contains(&nanos) { return Err(overflow()); }
    let seconds = nanos / 1_000_000_000; let fraction = nanos % 1_000_000_000;
    let mut value = format!("{:02}:{:02}", seconds / 3600, seconds / 60 % 60);
    if seconds % 60 != 0 || fraction != 0 { value.push_str(&format!(":{:02}", seconds % 60)); }
    if fraction != 0 { let digits = if fraction % 1_000_000 == 0 { 3 } else if fraction % 1000 == 0 { 6 } else { 9 }; value.push('.'); value.push_str(&format!("{fraction:09}")[..digits]); }
    Ok(value)
}
pub fn date(days: i64) -> Result<String> {
    Ok(CivilDate::from_epoch_day(days)?.to_string())
}

pub fn duration(nanos: i128) -> Result<String> {
    let ticks = i64::try_from(nanos).map_err(|_| overflow())?;
    Ok(crate::format_iso_duration(i128::from(ticks)))
}

pub fn interval(months: i32, days: i32, nanos: i64) -> String {
    let mut output = String::from("P");
    if months / 12 != 0 { output.push_str(&format!("{}Y", months / 12)); }
    if months % 12 != 0 { output.push_str(&format!("{}M", months % 12)); }
    if days != 0 { output.push_str(&format!("{days}D")); }
    if nanos != 0 { output.push_str(&crate::format_iso_duration(i128::from(nanos))[1..]); }
    output
}

pub fn timestamp_range(lower: i64, upper: i64) -> Result<String> {
    let endpoint = |ticks| timestamp(nanos(ticks, TimeUnit::Microsecond), Some("UTC"))
        .map(|text| format!("#time/zoned-date-time \"{text}\""));
    Ok(format!("[{} {}]", endpoint(lower)?, endpoint(upper)?))
}

fn overflow() -> Anomaly {
    Anomaly::incorrect("xtdb.expression/overflow-error", "data exception - overflow error")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temporal_spelling_preserves_zone_and_fraction() {
        assert_eq!(timestamp(1_234_000_000, Some("UTC")).unwrap(), "1970-01-01T00:00:01.234Z[UTC]");
        assert_eq!(time(1_000).unwrap(), "00:00:00.000001");
        assert_eq!(interval(14, -3, 500_000_000), "P1Y2M-3DT0.5S");
        assert!(duration(i128::from(i64::MAX) + 1).is_err());
    }
}
