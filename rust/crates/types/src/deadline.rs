pub fn valid_role(role: &str) -> bool {
    (1..=64).contains(&role.len())
        && role.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadline_role_is_bounded_ascii() {
        assert!(valid_role("Refresh_9-next"));
        assert!(valid_role(&"a".repeat(64)));
        assert!(!valid_role(&"a".repeat(65)));
        for invalid in ["", "réfresh", "a/b", "a b"] {
            assert!(!valid_role(invalid));
        }
    }
}
