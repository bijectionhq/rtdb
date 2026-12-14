use std::fs;
use std::path::Path;

fn collect_rs_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in fs::read_dir(dir).expect("read src dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn contains_word_token(line: &str, token: &str) -> bool {
    let mut start = 0;
    while let Some(offset) = line[start..].find(token) {
        let index = start + offset;
        let before_ok = index == 0
            || !line[..index]
                .chars()
                .next_back()
                .is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_');
        if before_ok {
            return true;
        }
        start = index + token.len();
    }
    false
}

#[test]
fn adapter_server_production_code_constructs_status_and_refusal_only_through_protocol_status() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let src_root = manifest.join("src");
    let protocol_root = manifest.join("../adapter-protocol/src");
    let status_file = protocol_root.join("status.rs");
    let mut files = Vec::new();
    collect_rs_files(&src_root, &mut files);
    collect_rs_files(&protocol_root, &mut files);
    assert!(!files.is_empty());

    let mut status_violations = Vec::new();
    let mut refusal_violations = Vec::new();
    let mut flight_error_violations = Vec::new();

    for path in files {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
        if name == "tests.rs" || name.ends_with("_tests.rs") {
            continue;
        }
        let is_status_module = path == status_file;
        let source = fs::read_to_string(&path).expect("read source file");

        let mut pending_cfg_test = false;
        let mut cfg_test_depth: usize = 0;

        for (line_no, raw_line) in source.lines().enumerate() {
            let trimmed = raw_line.trim();
            let code = trimmed.split("//").next().unwrap_or("").trim();

            if cfg_test_depth > 0 {
                for ch in code.chars() {
                    if ch == '{' {
                        cfg_test_depth += 1;
                    } else if ch == '}' {
                        cfg_test_depth = cfg_test_depth.saturating_sub(1);
                    }
                }
                continue;
            }
            if trimmed.starts_with("#[cfg(test)]") {
                pending_cfg_test = true;
                continue;
            }
            if pending_cfg_test {
                if trimmed.starts_with("#[") || code.is_empty() {
                    continue;
                }
                let opens = code.chars().filter(|&ch| ch == '{').count();
                let closes = code.chars().filter(|&ch| ch == '}').count();
                if opens > closes {
                    cfg_test_depth = opens - closes;
                    pending_cfg_test = false;
                    continue;
                }
                if code.ends_with(';') || (opens > 0 && opens == closes) {
                    pending_cfg_test = false;
                    continue;
                }
                continue;
            }

            if contains_word_token(code, "Status::") {
                let allowed = is_status_module && code.contains("Status::with_details_and_metadata(");
                if !allowed {
                    status_violations.push(format!("{}:{}: {}", path.display(), line_no + 1, trimmed));
                }
            }

            if contains_word_token(code, "flight::error::") && !is_status_module {
                flight_error_violations.push(format!("{}:{}: {}", path.display(), line_no + 1, trimmed));
            }

            let refusal_code = code.split_once("->").and_then(|(_, result)| result.split_once('{'))
                .filter(|(result, _)| matches!(result.trim(), "Refusal" | "proto::Refusal"))
                .map_or(code, |(_, body)| body);
            if contains_word_token(refusal_code, "Refusal {") || contains_word_token(refusal_code, "Refusal{") {
                let allowed = is_status_module
                    || code.contains("matches!(")
                    || code.contains("impl Refusal");
                if !allowed {
                    refusal_violations.push(format!("{}:{}: {}", path.display(), line_no + 1, trimmed));
                }
            }
        }
    }

    assert!(
        status_violations.is_empty(),
        "raw tonic::Status construction outside rtdb_adapter_protocol::status::status_with_metadata:\n{}",
        status_violations.join("\n")
    );
    assert!(
        flight_error_violations.is_empty(),
        "direct flight::error::* construction outside rtdb_adapter_protocol::status:\n{}",
        flight_error_violations.join("\n")
    );
    assert!(
        refusal_violations.is_empty(),
        "raw Refusal struct literal outside rtdb_adapter_protocol::status constructors:\n{}",
        refusal_violations.join("\n")
    );
}
