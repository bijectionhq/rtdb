//! Keeps the memory of this process out of core dumps. Each binary that holds rows, keys or credentials calls [`disable`]
//! right after it installs the panic hook, before it starts a thread or reads an argument. The embedded engine calls it
//! in the process that opens it, before it opens a database.

/// Turns off core dumps for this process: `RLIMIT_CORE` to zero on Unix, and on Linux `PR_SET_DUMPABLE` to zero, which also
/// keeps other processes of the same user from attaching to it or reading its memory. No other platform has such a
/// setting, and nothing changes there.
///
/// Root, `CAP_SYS_PTRACE`, the kernel, the hypervisor and physical access can still read the memory.
pub fn disable() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use rustix::process::{Resource, Rlimit, setrlimit};

        setrlimit(Resource::Core, Rlimit { current: Some(0), maximum: Some(0) })?;
    }
    #[cfg(target_os = "linux")]
    {
        use rustix::process::{DumpableBehavior, set_dumpable_behavior};

        set_dumpable_behavior(DumpableBehavior::NotDumpable)?;
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    #[test]
    fn a_process_that_disabled_core_dumps_leaves_none() {
        use rustix::process::{Resource, getrlimit};

        super::disable().unwrap();
        let limit = getrlimit(Resource::Core);
        assert_eq!((limit.current, limit.maximum), (Some(0), Some(0)));
        #[cfg(target_os = "linux")]
        {
            use rustix::process::{DumpableBehavior, dumpable_behavior};

            assert_eq!(dumpable_behavior().unwrap(), DumpableBehavior::NotDumpable);
        }
    }
}
