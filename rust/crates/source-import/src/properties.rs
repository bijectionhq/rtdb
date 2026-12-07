//! Offline Java `.properties` and JAAS `sasl.jaas.config` parsers (Pass F §3.5).

use std::collections::BTreeMap;

/// Parses a standard Java `.properties` file into key-value pairs.
pub fn parse_java_properties(input: &str) -> Result<BTreeMap<String, String>, String> {
    let mut map = BTreeMap::new();
    let mut lines = input.lines().peekable();
    while let Some(raw_line) = lines.next() {
        let mut line = raw_line.trim_start().to_owned();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            continue;
        }
        while line.ends_with('\\') && !line.ends_with("\\\\") {
            line.pop();
            if let Some(cont) = lines.next() {
                line.push_str(cont.trim_start());
            } else {
                break;
            }
        }
        let sep = line
            .find(['=', ':'])
            .ok_or_else(|| format!("Malformed Java property line: {line:?}"))?;
        let key = unescape_prop(line[..sep].trim())?;
        let value = unescape_prop(line[sep + 1..].trim())?;
        if key.is_empty() {
            return Err(format!("Empty property key in line: {line:?}"));
        }
        map.insert(key, value);
    }
    Ok(map)
}

fn unescape_prop(s: &str) -> Result<String, String> {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('\\') => out.push('\\'),
                Some('=') => out.push('='),
                Some(':') => out.push(':'),
                Some(other) => out.push(other),
                None => out.push('\\'),
            }
        } else {
            out.push(ch);
        }
    }
    Ok(out)
}

/// Parsed Java JAAS login module entry from `sasl.jaas.config`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JaasModule {
    pub class_name: String,
    pub control_flag: String,
    pub options: BTreeMap<String, String>,
}

/// Parses a single JAAS login module string (e.g.
/// `org.apache.kafka.common.security.scram.ScramLoginModule required username="u" password="p";`).
pub fn parse_jaas(input: &str) -> Result<JaasModule, String> {
    let trimmed = input.trim().trim_end_matches(';').trim();
    let mut tokens = Vec::new();
    let mut chars = trimmed.chars().peekable();
    while let Some(&ch) = chars.peek() {
        if ch.is_whitespace() {
            chars.next();
            continue;
        }
        if ch == '"' {
            chars.next();
            let mut val = String::new();
            let mut closed = false;
            while let Some(c) = chars.next() {
                if c == '\\' {
                    if let Some(esc) = chars.next() {
                        val.push(esc);
                    }
                } else if c == '"' {
                    closed = true;
                    break;
                } else {
                    val.push(c);
                }
            }
            if !closed {
                return Err("Unterminated quoted value in JAAS config".into());
            }
            tokens.push(val);
        } else {
            let mut tok = String::new();
            while let Some(&c) = chars.peek() {
                if c.is_whitespace() || c == '=' || c == '"' {
                    break;
                }
                tok.push(c);
                chars.next();
            }
            if !tok.is_empty() {
                tokens.push(tok);
            }
            if chars.peek() == Some(&'=') {
                chars.next();
                tokens.push("=".into());
            }
        }
    }
    if tokens.len() < 2 {
        return Err("JAAS entry requires login module class name and control flag".into());
    }
    let class_name = tokens[0].clone();
    let control_flag = tokens[1].clone();
    let mut options = BTreeMap::new();
    let mut i = 2;
    while i < tokens.len() {
        if i + 2 >= tokens.len() || tokens[i + 1] != "=" {
            return Err(format!("Malformed JAAS option near {:?}", tokens[i]));
        }
        options.insert(tokens[i].clone(), tokens[i + 2].clone());
        i += 3;
    }
    Ok(JaasModule {
        class_name,
        control_flag,
        options,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_java_properties_and_scram_jaas() {
        let props = parse_java_properties(
            "# comment\nbootstrap.servers=b1:9092,b2:9092\nsecurity.protocol=SASL_SSL\n",
        )
        .unwrap();
        assert_eq!(props.get("bootstrap.servers").map(String::as_str), Some("b1:9092,b2:9092"));

        let jaas = parse_jaas(
            r#"org.apache.kafka.common.security.scram.ScramLoginModule required username="alice" password="secret";"#,
        )
        .unwrap();
        assert_eq!(jaas.class_name, "org.apache.kafka.common.security.scram.ScramLoginModule");
        assert_eq!(jaas.options.get("username").map(String::as_str), Some("alice"));
        assert_eq!(jaas.options.get("password").map(String::as_str), Some("secret"));
    }
}
