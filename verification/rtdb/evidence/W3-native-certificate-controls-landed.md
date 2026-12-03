# W3 native-certificate-controls-landed

- SHA: `b7082cf2769d7e868f57f42a42387371b25f9a89`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-repair-cli.RLm0mjuc/join_lean_preview.py /tmp/r-w3-native-certificate.xMBibriA/CombinedCertificate.lean RTDB.Reclaim.NativeCertificate verification/rtdb/RTDB/Reclaim/NativeCertificate.lean verification/rtdb/RTDB/Reclaim/NativeCertificateControls.lean rust/crates/reclaim/qualification/CertificateMain.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B rust/crates/reclaim/qualification/certificate_cli_controls.py python3 -B /tmp/r-w3-native-certificate.xMBibriA/run_joined.py` (.): exit 0

Result: PASS

The tracked source and launcher elaborated together with the certificate controls.
The CLI recomputed SHA-256 over the statement in the Logkeeper decision domain, joined the installed certificate and read stages across separate captures, refused changed bytes and refused unrelated input.
The controls also cover malformed wire authority, a missing or overlapping witness, and local predecessors that appear after a dependent effect despite a matching intermediate event in another capture.
These are checks of recorded identities and the recorded roster.
Logkeeper supplies the authenticated certificate and roster.
The package build and axiom audit have a separate gate.
