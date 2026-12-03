# Local Multi qualification

Historical design and qualification record.
The current deployment contract is [RTDB Multi on the writer-driven journal](rtdb-multi-writer-driven.md).

This procedure ran the in-process Multi runtime through `rtdb dev --multi --multi-journal FILE` with its loopback TLS, authentication and custody profiles.
That runtime and those options have been removed, so the procedure no longer runs.
Multi now runs only as the `rtdb-multi` cell processes, which open their databases from the `domainStorage` section of their node configuration; see [the native runtime reference](rtdb-native-runtime.adoc).
