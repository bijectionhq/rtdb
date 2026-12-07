use std::collections::BTreeSet;

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

/// Closed WHATWG charset set backed by `encoding_rs` immutable tables (Pass F M12, I10-01, I10-40).
/// JDK-only charsets (EBCDIC, ISCII91, ISO-2022-CN/KR, HKSCS/Solaris Big5 variants, etc.) are
/// unrepresentable at runtime and refused by the offline import tool.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Charset {
    #[default]
    Utf8,
    Ibm866,
    Iso88592,
    Iso88593,
    Iso88594,
    Iso88595,
    Iso88596,
    Iso88597,
    Iso88598,
    Iso88598I,
    Iso885910,
    Iso885913,
    Iso885914,
    Iso885915,
    Iso885916,
    Koi8R,
    Koi8U,
    Macintosh,
    Windows874,
    Windows1250,
    Windows1251,
    Windows1252,
    Windows1253,
    Windows1254,
    Windows1255,
    Windows1256,
    Windows1257,
    Windows1258,
    XMacCyrillic,
    Gbk,
    Gb18030,
    Big5,
    EucJp,
    Iso2022Jp,
    ShiftJis,
    EucKr,
    Utf16Be,
    Utf16Le,
}

impl Charset {
    /// Canonical WHATWG encoding name (matches `encoding_rs::Encoding::name()`).
    pub const fn whatwg_name(self) -> &'static str {
        match self {
            Self::Utf8 => "UTF-8",
            Self::Ibm866 => "IBM866",
            Self::Iso88592 => "ISO-8859-2",
            Self::Iso88593 => "ISO-8859-3",
            Self::Iso88594 => "ISO-8859-4",
            Self::Iso88595 => "ISO-8859-5",
            Self::Iso88596 => "ISO-8859-6",
            Self::Iso88597 => "ISO-8859-7",
            Self::Iso88598 => "ISO-8859-8",
            Self::Iso88598I => "ISO-8859-8-I",
            Self::Iso885910 => "ISO-8859-10",
            Self::Iso885913 => "ISO-8859-13",
            Self::Iso885914 => "ISO-8859-14",
            Self::Iso885915 => "ISO-8859-15",
            Self::Iso885916 => "ISO-8859-16",
            Self::Koi8R => "KOI8-R",
            Self::Koi8U => "KOI8-U",
            Self::Macintosh => "macintosh",
            Self::Windows874 => "windows-874",
            Self::Windows1250 => "windows-1250",
            Self::Windows1251 => "windows-1251",
            Self::Windows1252 => "windows-1252",
            Self::Windows1253 => "windows-1253",
            Self::Windows1254 => "windows-1254",
            Self::Windows1255 => "windows-1255",
            Self::Windows1256 => "windows-1256",
            Self::Windows1257 => "windows-1257",
            Self::Windows1258 => "windows-1258",
            Self::XMacCyrillic => "x-mac-cyrillic",
            Self::Gbk => "GBK",
            Self::Gb18030 => "gb18030",
            Self::Big5 => "Big5",
            Self::EucJp => "EUC-JP",
            Self::Iso2022Jp => "ISO-2022-JP",
            Self::ShiftJis => "Shift_JIS",
            Self::EucKr => "EUC-KR",
            Self::Utf16Be => "UTF-16BE",
            Self::Utf16Le => "UTF-16LE",
        }
    }

    /// Parses a standard WHATWG label (trimmed ASCII case-insensitive). Refuses JDK-only charsets.
    pub fn from_whatwg_label(label: &str) -> Result<Self> {
        let normalized = label.trim().to_ascii_lowercase();
        let charset = match normalized.as_str() {
            "utf-8" | "utf8" | "unicode-1-1-utf-8" => Self::Utf8,
            "866" | "cp866" | "csibm866" | "ibm866" => Self::Ibm866,
            "csisolatin2" | "iso-8859-2" | "iso-ir-101" | "iso8859-2" | "iso88592" | "iso_8859-2" | "l2" | "latin2" => Self::Iso88592,
            "csisolatin3" | "iso-8859-3" | "iso-ir-109" | "iso8859-3" | "iso88593" | "iso_8859-3" | "l3" | "latin3" => Self::Iso88593,
            "csisolatin4" | "iso-8859-4" | "iso-ir-110" | "iso8859-4" | "iso88594" | "iso_8859-4" | "l4" | "latin4" => Self::Iso88594,
            "csisolatincyrillic" | "cyrillic" | "iso-8859-5" | "iso-ir-144" | "iso8859-5" | "iso88595" | "iso_8859-5" => Self::Iso88595,
            "arabic" | "asmo-708" | "csiso88596e" | "csiso88596i" | "csisolatinarabic" | "ecma-114" | "iso-8859-6" | "iso-8859-6-e" | "iso-8859-6-i" | "iso-ir-127" | "iso8859-6" | "iso88596" | "iso_8859-6" => Self::Iso88596,
            "csisolatingreek" | "ecma-118" | "elot_928" | "greek" | "greek8" | "iso-8859-7" | "iso-ir-126" | "iso8859-7" | "iso88597" | "iso_8859-7" | "sun_eu_greek" => Self::Iso88597,
            "csiso88598e" | "csisolatinhebrew" | "hebrew" | "iso-8859-8" | "iso-8859-8-e" | "iso-ir-138" | "iso8859-8" | "iso88598" | "iso_8859-8" | "visual" => Self::Iso88598,
            "csiso88598i" | "iso-8859-8-i" | "logical" => Self::Iso88598I,
            "csisolatin6" | "iso-8859-10" | "iso-ir-157" | "iso8859-10" | "iso885910" | "l6" | "latin6" => Self::Iso885910,
            "iso-8859-13" | "iso8859-13" | "iso885913" => Self::Iso885913,
            "iso-8859-14" | "iso8859-14" | "iso885914" => Self::Iso885914,
            "csisolatin9" | "iso-8859-15" | "iso8859-15" | "iso885915" | "iso_8859-15" | "l9" => Self::Iso885915,
            "iso-8859-16" => Self::Iso885916,
            "cskoi8r" | "koi" | "koi8" | "koi8-r" | "koi8_r" => Self::Koi8R,
            "koi8-ru" | "koi8-u" => Self::Koi8U,
            "csmacintosh" | "mac" | "macintosh" | "x-mac-roman" => Self::Macintosh,
            "dos-874" | "iso-8859-11" | "iso8859-11" | "iso885911" | "tis-620" | "windows-874" => Self::Windows874,
            "cp1250" | "windows-1250" | "x-cp1250" => Self::Windows1250,
            "cp1251" | "windows-1251" | "x-cp1251" => Self::Windows1251,
            "ansi_x3.4-1968" | "ascii" | "cp1252" | "cp819" | "csisolatin1" | "ibm819" | "iso-8859-1" | "iso-ir-100" | "iso8859-1" | "iso88591" | "iso_8859-1" | "l1" | "latin1" | "us-ascii" | "windows-1252" | "x-cp1252" => Self::Windows1252,
            "cp1253" | "windows-1253" | "x-cp1253" => Self::Windows1253,
            "cp1254" | "csisolatin5" | "iso-8859-9" | "iso-ir-148" | "iso8859-9" | "iso88599" | "iso_8859-9" | "l5" | "latin5" | "windows-1254" | "x-cp1254" => Self::Windows1254,
            "cp1255" | "windows-1255" | "x-cp1255" => Self::Windows1255,
            "cp1256" | "windows-1256" | "x-cp1256" => Self::Windows1256,
            "cp1257" | "windows-1257" | "x-cp1257" => Self::Windows1257,
            "cp1258" | "windows-1258" | "x-cp1258" => Self::Windows1258,
            "x-mac-cyrillic" | "x-mac-ukrainian" => Self::XMacCyrillic,
            "chinese" | "csgb2312" | "csiso58gb231280" | "gb2312" | "gb_2312" | "gb_2312-80" | "gbk" | "iso-ir-58" | "x-gbk" => Self::Gbk,
            "gb18030" => Self::Gb18030,
            "big5" | "big5-hkscs" | "cn-big5" | "csbig5" | "x-x-big5" => Self::Big5,
            "cseucpkdfmtjapanese" | "euc-jp" | "x-euc-jp" => Self::EucJp,
            "csiso2022jp" | "iso-2022-jp" => Self::Iso2022Jp,
            "csshiftjis" | "ms932" | "ms_kanji" | "shift-jis" | "shift_jis" | "sjis" | "windows-31j" | "x-sjis" => Self::ShiftJis,
            "cseuckr" | "csksc56011987" | "euc-kr" | "iso-ir-149" | "korean" | "ks_c_5601-1987" | "ks_c_5601-1989" | "ksc5601" | "ksc_5601" | "windows-949" => Self::EucKr,
            "utf-16be" => Self::Utf16Be,
            "utf-16" | "utf-16le" => Self::Utf16Le,
            _ => {
                return Err(Anomaly::incorrect(
                    "rtdb/source-invalid-charset",
                    format!("Charset {label:?} is not in RTDB's closed WHATWG charset set"),
                ));
            }
        };
        Ok(charset)
    }
}

/// Reader schema selection folded on the binding (Pass F M13, I10-11).
/// `Latest` and metadata-driven schema switching are unrepresentable.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ReaderSchema {
    /// Decode each record under its own immutable writer schema id.
    #[default]
    WriterSchema,
    /// Project every record onto one immutable `(subject, version)` schema coordinate.
    Pinned { subject: String, version: i32 },
}

impl ReaderSchema {
    pub fn pinned(subject: impl Into<String>, version: i32) -> Result<Self> {
        let subject = subject.into();
        if subject.is_empty() || version <= 0 {
            return Err(Anomaly::incorrect(
                "rtdb/source-misconfigured",
                "Pinned reader schema requires a non-empty subject and positive version",
            ));
        }
        Ok(Self::Pinned { subject, version })
    }
}

/// Folded decode environment (Pass F §1.4, §3.2, M12, M13, M14, M15).
/// No locale, no `latest`, and no decoder-semantics revision field.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecodeEnvironment {
    /// IANA zone validated against RTDB's pinned tzdb (default `"UTC"`).
    pub timezone: String,
    /// Closed WHATWG charset used for byte-encoded string fields (default `Utf8`).
    pub charset: Charset,
    /// Reader schema coordinate (`WriterSchema` or `Pinned`).
    pub reader_schema: ReaderSchema,
    /// Opt-in schema-qualified Postgres type names decoded as text (e.g. `"public.citext"`).
    pub text_types: BTreeSet<String>,
}

impl Default for DecodeEnvironment {
    fn default() -> Self {
        Self {
            timezone: "UTC".into(),
            charset: Charset::Utf8,
            reader_schema: ReaderSchema::WriterSchema,
            text_types: BTreeSet::new(),
        }
    }
}

impl DecodeEnvironment {
    pub fn validate(&self) -> Result<()> {
        if self.timezone.is_empty() {
            return Err(Anomaly::incorrect(
                "rtdb/source-misconfigured",
                "DecodeEnvironment timezone must be a non-empty IANA zone name",
            ));
        }
        if let ReaderSchema::Pinned { subject, version } = &self.reader_schema
            && (subject.is_empty() || *version <= 0)
        {
            return Err(Anomaly::incorrect(
                "rtdb/source-misconfigured",
                "Pinned reader schema requires a non-empty subject and positive version",
            ));
        }
        for ty in &self.text_types {
            let mut parts = ty.split('.');
            let schema = parts.next().unwrap_or("");
            let name = parts.next().unwrap_or("");
            if schema.is_empty() || name.is_empty() || parts.next().is_some() {
                return Err(Anomaly::incorrect(
                    "rtdb/source-misconfigured",
                    format!("Postgres text_types entry {ty:?} must be schema-qualified as schema.type"),
                ));
            }
        }
        Ok(())
    }
}

/// How the supervisor handles a value-admission [`Refusal`](crate::RefusalSummary) (Pass F §3.3, M16).
/// DLQ is deleted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalPolicy {
    /// Default: fold durable `BindingState::Halted(HaltedReason::Refused(..))`.
    #[default]
    Halt,
    /// Write a payload-free quarantine row in the same record as the cursor advance.
    Quarantine,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn charset_accepts_whatwg_and_refuses_jdk_only_names() {
        assert_eq!(Charset::from_whatwg_label("UTF-8").unwrap(), Charset::Utf8);
        assert_eq!(Charset::from_whatwg_label("latin1").unwrap(), Charset::Windows1252);
        assert_eq!(Charset::from_whatwg_label("shift_jis").unwrap(), Charset::ShiftJis);
        for jdk_only in ["IBM037", "Cp500", "x-ISCII91", "ISO-2022-CN", "x-IBM949C", "x-EUC-TW"] {
            assert_eq!(
                Charset::from_whatwg_label(jdk_only).unwrap_err().code,
                "rtdb/source-invalid-charset"
            );
        }
    }

    #[test]
    fn decode_environment_validates_schema_qualified_text_types_and_pinned_schema() {
        let mut env = DecodeEnvironment::default();
        env.validate().unwrap();
        env.text_types.insert("public.citext".into());
        env.validate().unwrap();
        env.text_types.insert("citext".into());
        assert_eq!(env.validate().unwrap_err().code, "rtdb/source-misconfigured");
        assert_eq!(ReaderSchema::pinned("orders", 0).unwrap_err().code, "rtdb/source-misconfigured");
        assert!(ReaderSchema::pinned("orders-value", 3).is_ok());
    }
}
