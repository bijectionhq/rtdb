//! The simulation executor installs its seeded stream only for the duration of a run.

#[cfg(any(test, feature = "deterministic"))]
type Draw = Box<dyn Fn(&mut [u8])>;

#[cfg(any(test, feature = "deterministic"))]
thread_local! {
    static STREAM: std::cell::RefCell<Option<Draw>> = const { std::cell::RefCell::new(None) };
}

pub fn is_deterministic_thread() -> bool {
    #[cfg(any(test, feature = "deterministic"))]
    {
        STREAM.with(|stream| stream.borrow().is_some())
    }
    #[cfg(not(any(test, feature = "deterministic")))]
    {
        false
    }
}

#[cfg(any(test, feature = "deterministic"))]
pub fn try_fill_thread_entropy(dest: &mut [u8]) -> bool {
    STREAM.with(|stream| {
        let active = stream.borrow();
        let Some(draw) = active.as_ref() else { return false };
        draw(dest);
        true
    })
}

#[cfg(any(test, feature = "deterministic"))]
pub fn with_entropy<T>(draw: impl Fn(&mut [u8]) + 'static, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<Draw>);
    impl Drop for Restore {
        fn drop(&mut self) { STREAM.set(self.0.take()); }
    }
    let _restore = Restore(STREAM.replace(Some(Box::new(draw))));
    run()
}

#[test]
fn nested_runs_restore_the_stream_even_when_unwinding() {
    assert!(!is_deterministic_thread());
    with_entropy(|bytes| bytes.fill(1), || {
        assert!(is_deterministic_thread());
        let _ = std::panic::catch_unwind(|| with_entropy(|bytes| bytes.fill(2), || panic!()));
        let mut bytes = [0];
        assert!(try_fill_thread_entropy(&mut bytes));
        assert_eq!(bytes, [1]);
    });
    assert!(!is_deterministic_thread());
}
