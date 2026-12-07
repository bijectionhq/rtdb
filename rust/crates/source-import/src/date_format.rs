//! Offline translator from Java `SimpleDateFormat` patterns to RTDB's native locale-free
//! [`TimestampFormat`](rtdb_record_decode::TimestampFormat) grammar (Pass F §3.5, M12).
//!
//! Refuses locale text (`MMM`, `MMMM`, `EEE`, `a`, `z`), two-digit-year pivots (`yy`), and
//! week-based fields (`Y`, `w`, `W`, `u`) with a clear diagnostic.

use rtdb_record_decode::TimestampFormat;

/// Translates a Java `SimpleDateFormat` pattern into RTDB's native grammar, validating that the
/// resulting pattern compiles cleanly under [`TimestampFormat::parse`].
pub fn translate_simple_date_format(pattern: &str) -> Result<String, String> {
    let bytes = pattern.as_bytes();
    let mut i = 0;
    let mut out = String::with_capacity(pattern.len());
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            out.push('\'');
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    out.push('\'');
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\'' {
                        out.push('\'');
                        i += 1;
                    } else {
                        closed = true;
                        break;
                    }
                } else {
                    let ch = pattern[i..].chars().next().unwrap();
                    out.push(ch);
                    i += ch.len_utf8();
                }
            }
            if !closed {
                return Err("Unterminated literal quote in SimpleDateFormat pattern".into());
            }
            continue;
        }
        if b.is_ascii_alphabetic() {
            let start = i;
            while i < bytes.len() && bytes[i] == b {
                i += 1;
            }
            let run = &pattern[start..i];
            match run {
                "yyyy" => out.push_str("YYYY"),
                "yy" | "y" => {
                    return Err(format!(
                        "Two-digit year pivot {run:?} is refused; use 4-digit year yyyy"
                    ));
                }
                "MM" => out.push_str("MM"),
                "MMM" | "MMMM" | "E" | "EE" | "EEE" | "EEEE" | "a" | "G" | "z" | "zzzz" => {
                    return Err(format!(
                        "Locale-dependent SimpleDateFormat token {run:?} is refused"
                    ));
                }
                "Y" | "YY" | "YYYY" | "w" | "ww" | "W" | "u" => {
                    return Err(format!(
                        "Week-based SimpleDateFormat token {run:?} is refused"
                    ));
                }
                "dd" => out.push_str("DD"),
                "HH" => out.push_str("HH"),
                "mm" => out.push_str("mm"),
                "ss" => out.push_str("ss"),
                "SSS" => out.push_str("SSS"),
                "SSSSSS" => out.push_str("SSSSSS"),
                "X" | "XX" | "XXX" | "Z" => out.push_str("XXX"),
                other => {
                    return Err(format!(
                        "Unsupported SimpleDateFormat token {other:?} cannot be translated"
                    ));
                }
            }
        } else {
            let ch = pattern[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    TimestampFormat::parse(&out)
        .map_err(|r| format!("Translated pattern {out:?} failed native validation: {r}"))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn translates_valid_simple_date_format_and_refuses_locale_two_digit_and_week_fields() {
        assert_eq!(
            translate_simple_date_format("yyyy-MM-dd'T'HH:mm:ss.SSSXXX").unwrap(),
            "YYYY-MM-DD'T'HH:mm:ss.SSSXXX"
        );
        assert!(translate_simple_date_format("yy-MM-dd").is_err());
        assert!(translate_simple_date_format("yyyy-MMM-dd").is_err());
        assert!(translate_simple_date_format("YYYY-ww-dd").is_err());
        assert!(translate_simple_date_format("EEE, dd MMM yyyy").is_err());
    }
}
