//! What a process prints when it panics. Each binary that serves a cell installs this hook as the first statement of its
//! `main`. A library in another program's process installs none: the hook belongs to that program.

/// Prints the thread, the place and the stack of a panic, and its text only if the program holds that text as a
/// constant. Every other panic is formatted from what the process held: an unwrapped refusal quotes a statement and a
/// slice error quotes a cell, and the process's log outlives their erasure.
///
/// The stack is always captured. A panic inside a dependency names a line of that dependency as its place, and only the
/// stack leads to the caller. It holds names of functions and files, and no value.
pub fn withhold_panic_values() {
    std::panic::set_hook(Box::new(|panic| {
        use std::io::Write;
        let thread = std::thread::current();
        let _ = writeln!(
            std::io::stderr(), "thread '{}' panicked at {}: {}\n{}", crate::effects_step::thread_name(thread.name()),
            panic.location().map_or_else(|| "an unknown place".to_owned(), ToString::to_string),
            constant_panic_text(panic.payload()), std::backtrace::Backtrace::force_capture(),
        );
    }));
}

fn constant_panic_text(payload: &dyn std::any::Any) -> &'static str {
    crate::effects_step::panic_text(payload.downcast_ref::<&'static str>().copied())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panic_prints_no_text_that_was_formatted_from_a_value() {
        let withheld = "the text is withheld because it can quote data";
        assert_eq!(constant_panic_text(&String::from("a closed queue")), withheld);
        assert_eq!(constant_panic_text(&42u32), withheld);
        assert_eq!(constant_panic_text(&"a closed queue"), "a closed queue");
        let secret = std::hint::black_box("4111 1111");
        let formatted = std::panic::catch_unwind(|| panic!("cell {secret}")).unwrap_err();
        assert!(!constant_panic_text(formatted.as_ref()).contains("4111"));
        let refused = std::panic::catch_unwind(|| Err::<(), _>(secret).unwrap()).unwrap_err();
        assert!(!constant_panic_text(refused.as_ref()).contains("4111"));
        let constant = std::panic::catch_unwind(|| panic!("a closed queue")).unwrap_err();
        assert_eq!(constant_panic_text(constant.as_ref()), "a closed queue");
    }
}
