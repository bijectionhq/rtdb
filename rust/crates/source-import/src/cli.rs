use std::env;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use rtdb_source_import::java_keystore::StoreFormat;
use rtdb_source_import::keystore::{export_keystore_identity_pem, export_truststore_pem};
use rtdb_value::error::{Anomaly, Result};
use zeroize::Zeroizing;

pub(crate) const USAGE: &str = "\
Usage:
  rtdb-source-import kafka <topic> <connect.properties>
  rtdb-source-import keystore --input <PATH> --certificate-out <PATH> --private-key-out <PATH> [OPTIONS]
  rtdb-source-import keystore --truststore --input <PATH> --certificate-out <PATH> [OPTIONS]

Keystore options:
  --input <PATH>               Java JKS or PKCS#12 keystore/truststore file (required)
  --certificate-out <PATH>     Output path for PEM certificate chain or truststore bundle (required)
  --private-key-out <PATH>     Output path for unencrypted PKCS#8 PEM private key, mode 0600 on Unix
                               (required in identity mode; forbidden with --truststore)
  --truststore                 Export trusted X.509 certificates as a PEM bundle instead of an identity
  --alias <NAME>               Select one private-key alias from a multi-entry keystore (identity mode only)
  --password <PASSWORD>        Store password (prefer --password-env or --password-file in shared environments)
  --password-env <VAR>         Read store password from environment variable VAR
  --password-file <PATH>       Read store password from file PATH (strips one trailing newline)
  --key-password <PASSWORD>    Private-key password when distinct from store password (identity mode only)
  --key-password-env <VAR>     Read private-key password from environment variable VAR (identity mode only)
  --key-password-file <PATH>   Read private-key password from file PATH (identity mode only)
  -h, --help                   Show this help text";

#[derive(PartialEq, Eq)]
pub(crate) enum PasswordSource {
    Literal(Zeroizing<String>),
    Env(String),
    File(PathBuf),
}

impl fmt::Debug for PasswordSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Literal(_) => f.write_str("PasswordSource::Literal(<redacted>)"),
            Self::Env(var) => f.debug_tuple("PasswordSource::Env").field(var).finish(),
            Self::File(path) => f.debug_tuple("PasswordSource::File").field(path).finish(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum KeystoreMode {
    Identity {
        certificate_out: PathBuf,
        private_key_out: PathBuf,
        key_password: Option<PasswordSource>,
        alias: Option<String>,
    },
    Truststore {
        certificate_out: PathBuf,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct KeystoreCommand {
    pub(crate) input: PathBuf,
    pub(crate) store_password: Option<PasswordSource>,
    pub(crate) mode: KeystoreMode,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Command {
    Help,
    Kafka { topic: String, path: PathBuf },
    Keystore(KeystoreCommand),
}

pub(crate) fn parse_args(args: &[String]) -> Result<Command> {
    let Some((first, rest)) = args.split_first() else {
        return Err(usage("A subcommand is required (kafka or keystore)"));
    };
    match first.as_str() {
        "help" | "--help" | "-h" => Ok(Command::Help),
        "kafka" => parse_kafka(rest),
        "keystore" => parse_keystore(rest),
        other => Err(usage(format!("Unknown subcommand {other:?}"))),
    }
}

fn parse_kafka(args: &[String]) -> Result<Command> {
    if matches!(args, [flag] if flag == "--help" || flag == "-h") {
        return Ok(Command::Help);
    }
    if args.len() != 2 {
        return Err(usage("kafka expects <topic> <connect.properties>"));
    }
    Ok(Command::Kafka {
        topic: args[0].clone(),
        path: PathBuf::from(&args[1]),
    })
}

fn parse_keystore(args: &[String]) -> Result<Command> {
    let mut input: Option<PathBuf> = None;
    let mut certificate_out: Option<PathBuf> = None;
    let mut private_key_out: Option<PathBuf> = None;
    let mut truststore = false;
    let mut alias: Option<String> = None;
    let mut store_password: Option<PasswordSource> = None;
    let mut key_password: Option<PasswordSource> = None;

    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--help" || arg == "-h" {
            return Ok(Command::Help);
        }
        let Some(flag_body) = arg.strip_prefix("--") else {
            return Err(usage(format!("Unexpected argument {arg:?}")));
        };
        let (name, inline_value) = match flag_body.split_once('=') {
            Some((name, value)) => (name, Some(value)),
            None => (flag_body, None),
        };

        let mut take_value = |flag_name: &str| -> Result<String> {
            if let Some(value) = inline_value {
                Ok(value.to_owned())
            } else {
                i += 1;
                args.get(i)
                    .cloned()
                    .ok_or_else(|| usage(format!("--{flag_name} requires a value")))
            }
        };

        match name {
            "truststore" => {
                if inline_value.is_some() {
                    return Err(usage("--truststore takes no value"));
                }
                if truststore {
                    return Err(usage("--truststore was specified more than once"));
                }
                truststore = true;
            }
            "input" => {
                set_once(&mut input, PathBuf::from(take_value("input")?), "--input")?;
            }
            "certificate-out" => {
                set_once(
                    &mut certificate_out,
                    PathBuf::from(take_value("certificate-out")?),
                    "--certificate-out",
                )?;
            }
            "private-key-out" => {
                set_once(
                    &mut private_key_out,
                    PathBuf::from(take_value("private-key-out")?),
                    "--private-key-out",
                )?;
            }
            "alias" => {
                set_once(&mut alias, take_value("alias")?, "--alias")?;
            }
            "password" => {
                set_password_once(
                    &mut store_password,
                    PasswordSource::Literal(Zeroizing::new(take_value("password")?)),
                    "store password (--password, --password-env, --password-file)",
                )?;
            }
            "password-env" => {
                let var = take_value("password-env")?;
                if var.is_empty() {
                    return Err(usage("--password-env requires a non-empty variable name"));
                }
                set_password_once(
                    &mut store_password,
                    PasswordSource::Env(var),
                    "store password (--password, --password-env, --password-file)",
                )?;
            }
            "password-file" => {
                set_password_once(
                    &mut store_password,
                    PasswordSource::File(PathBuf::from(take_value("password-file")?)),
                    "store password (--password, --password-env, --password-file)",
                )?;
            }
            "key-password" => {
                set_password_once(
                    &mut key_password,
                    PasswordSource::Literal(Zeroizing::new(take_value("key-password")?)),
                    "key password (--key-password, --key-password-env, --key-password-file)",
                )?;
            }
            "key-password-env" => {
                let var = take_value("key-password-env")?;
                if var.is_empty() {
                    return Err(usage("--key-password-env requires a non-empty variable name"));
                }
                set_password_once(
                    &mut key_password,
                    PasswordSource::Env(var),
                    "key password (--key-password, --key-password-env, --key-password-file)",
                )?;
            }
            "key-password-file" => {
                set_password_once(
                    &mut key_password,
                    PasswordSource::File(PathBuf::from(take_value("key-password-file")?)),
                    "key password (--key-password, --key-password-env, --key-password-file)",
                )?;
            }
            unknown => {
                return Err(usage(format!("Unknown keystore option --{unknown}")));
            }
        }
        i += 1;
    }

    let input = input.ok_or_else(|| usage("--input is required"))?;
    let certificate_out = certificate_out.ok_or_else(|| usage("--certificate-out is required"))?;

    let mode = if truststore {
        if private_key_out.is_some() {
            return Err(usage("--private-key-out cannot be used with --truststore"));
        }
        if alias.is_some() {
            return Err(usage("--alias cannot be used with --truststore"));
        }
        if key_password.is_some() {
            return Err(usage("--key-password* options cannot be used with --truststore"));
        }
        KeystoreMode::Truststore { certificate_out }
    } else {
        let private_key_out = private_key_out.ok_or_else(|| {
            usage("--private-key-out is required unless --truststore is specified")
        })?;
        if certificate_out == private_key_out {
            return Err(usage("--certificate-out and --private-key-out must be distinct paths"));
        }
        KeystoreMode::Identity {
            certificate_out,
            private_key_out,
            key_password,
            alias,
        }
    };

    Ok(Command::Keystore(KeystoreCommand {
        input,
        store_password,
        mode,
    }))
}

fn set_once<T>(slot: &mut Option<T>, value: T, flag: &str) -> Result<()> {
    if slot.is_some() {
        return Err(usage(format!("{flag} was specified more than once")));
    }
    *slot = Some(value);
    Ok(())
}

fn set_password_once(
    slot: &mut Option<PasswordSource>,
    value: PasswordSource,
    kind: &str,
) -> Result<()> {
    if slot.is_some() {
        return Err(usage(format!("Specify at most one {kind}")));
    }
    *slot = Some(value);
    Ok(())
}

/// Why a keystore export failed: a usage error the operator fixes on the command line, or a failure of the export.
#[derive(Debug)]
pub(crate) enum KeystoreFailure {
    Usage(Anomaly),
    Failed(Anomaly),
}

impl KeystoreFailure {
    pub(crate) fn anomaly(&self) -> &Anomaly {
        match self {
            Self::Usage(anomaly) | Self::Failed(anomaly) => anomaly,
        }
    }

    /// The process exit code: 2 for a usage error, 1 for a failed export.
    pub(crate) fn exit_code(&self) -> u8 {
        match self {
            Self::Usage(_) => 2,
            Self::Failed(_) => 1,
        }
    }
}

impl From<Anomaly> for KeystoreFailure {
    fn from(anomaly: Anomaly) -> Self {
        Self::Failed(anomaly)
    }
}

pub(crate) fn run_keystore(command: &KeystoreCommand) -> std::result::Result<(), KeystoreFailure> {
    run_keystore_with_env(command, |var| env::var(var))
}

fn run_keystore_with_env(
    command: &KeystoreCommand,
    lookup_env: impl Fn(&str) -> std::result::Result<String, env::VarError>,
) -> std::result::Result<(), KeystoreFailure> {
    let bytes = fs::read(&command.input).map_err(|error| {
        io_error(format!(
            "Failed to read keystore {}: {error}",
            command.input.display()
        ))
    })?;
    let store_password = command
        .store_password
        .as_ref()
        .map(|source| resolve_password(source, &lookup_env))
        .transpose()?;

    match &command.mode {
        KeystoreMode::Identity {
            certificate_out,
            private_key_out,
            key_password,
            alias,
        } => {
            let key_password = key_password
                .as_ref()
                .map(|source| resolve_password(source, &lookup_env))
                .transpose()?;
            let exported = export_keystore_identity_pem(
                &bytes,
                StoreFormat::Java,
                store_password.as_deref().map(String::as_str),
                key_password.as_deref().map(String::as_str),
                alias.as_deref(),
            )?;
            write_private_file(private_key_out, &exported.private_key_pem)?;
            write_public_file(certificate_out, &exported.certificate_chain_pem)?;
            Ok(())
        }
        KeystoreMode::Truststore { certificate_out } => {
            let exported = export_truststore_pem(
                &bytes,
                StoreFormat::Java,
                store_password.as_deref().map(String::as_str),
            )?;
            write_public_file(certificate_out, &exported.certificates_pem)?;
            Ok(())
        }
    }
}

fn resolve_password(
    source: &PasswordSource,
    lookup_env: impl Fn(&str) -> std::result::Result<String, env::VarError>,
) -> std::result::Result<Zeroizing<String>, KeystoreFailure> {
    match source {
        PasswordSource::Literal(secret) => Ok(secret.clone()),
        PasswordSource::Env(var) => match lookup_env(var) {
            Ok(secret) => Ok(Zeroizing::new(secret)),
            Err(env::VarError::NotPresent) => {
                Err(KeystoreFailure::Usage(usage(format!("Environment variable {var} is not set"))))
            }
            Err(env::VarError::NotUnicode(_)) => Err(Anomaly::from_code(rtdb_source_import::errors::INVALID_KEYSTORE, format!("Environment variable {var} is not valid UTF-8")).into()),
        },
        PasswordSource::File(path) => {
            let raw_bytes = Zeroizing::new(fs::read(path).map_err(|error| {
                io_error(format!(
                    "Failed to read password file {}: {error}",
                    path.display()
                ))
            })?);
            let raw = std::str::from_utf8(&raw_bytes).map_err(|_| {
                Anomaly::from_code(rtdb_source_import::errors::INVALID_KEYSTORE, format!("Password file {} is not valid UTF-8", path.display()))
            })?;
            let trimmed = raw
                .strip_suffix('\n')
                .map(|line| line.strip_suffix('\r').unwrap_or(line))
                .unwrap_or(raw);
            Ok(Zeroizing::new(trimmed.to_owned()))
        }
    }
}

fn write_private_file(path: &Path, bytes: &[u8]) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_file() => {
            return Err(io_error(format!(
                "Private key output {} must be a regular file",
                path.display()
            )));
        }
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => {
            return Err(io_error(format!(
                "Failed to inspect private key output {}: {error}",
                path.display()
            )));
        }
    }

    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).map_err(|error| {
        io_error(format!(
            "Failed to open private key output {}: {error}",
            path.display()
        ))
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|error| {
                io_error(format!(
                    "Failed to set permissions on private key output {}: {error}",
                    path.display()
                ))
            })?;
    }
    file.write_all(bytes).map_err(|error| {
        io_error(format!(
            "Failed to write private key output {}: {error}",
            path.display()
        ))
    })?;
    file.flush().map_err(|error| {
        io_error(format!(
            "Failed to flush private key output {}: {error}",
            path.display()
        ))
    })
}

fn write_public_file(path: &Path, bytes: &[u8]) -> Result<()> {
    fs::write(path, bytes).map_err(|error| {
        io_error(format!(
            "Failed to write certificate output {}: {error}",
            path.display()
        ))
    })
}

pub(crate) fn usage(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(rtdb_source_import::errors::USAGE, message.into())
}

fn io_error(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(rtdb_source_import::errors::IO, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| (*v).to_owned()).collect()
    }

    #[test]
    fn parses_identity_and_truststore_commands_and_rejects_illegal_combinations() {
        let identity = parse_args(&args(&[
            "keystore",
            "--input",
            "server.p12",
            "--password-env=STORE_PASS",
            "--key-password-file",
            "key.pass",
            "--certificate-out",
            "cert.pem",
            "--private-key-out=key.pem",
            "--alias",
            "pgwire",
        ]))
        .unwrap();
        assert_eq!(
            identity,
            Command::Keystore(KeystoreCommand {
                input: PathBuf::from("server.p12"),
                store_password: Some(PasswordSource::Env("STORE_PASS".into())),
                mode: KeystoreMode::Identity {
                    certificate_out: PathBuf::from("cert.pem"),
                    private_key_out: PathBuf::from("key.pem"),
                    key_password: Some(PasswordSource::File(PathBuf::from("key.pass"))),
                    alias: Some("pgwire".into()),
                },
            })
        );

        let truststore = parse_args(&args(&[
            "keystore",
            "--truststore",
            "--input",
            "trust.jks",
            "--certificate-out",
            "ca.pem",
        ]))
        .unwrap();
        assert_eq!(
            truststore,
            Command::Keystore(KeystoreCommand {
                input: PathBuf::from("trust.jks"),
                store_password: None,
                mode: KeystoreMode::Truststore {
                    certificate_out: PathBuf::from("ca.pem"),
                },
            })
        );

        for invalid in [
            vec!["keystore"],
            vec!["keystore", "--input", "a.jks", "--certificate-out", "c.pem"],
            vec!["keystore", "--input", "a.jks", "--private-key-out", "k.pem"],
            vec!["keystore", "--input", "a.jks", "--certificate-out", "same.pem", "--private-key-out", "same.pem"],
            vec!["keystore", "--truststore", "--input", "a.jks", "--certificate-out", "c.pem", "--private-key-out", "k.pem"],
            vec!["keystore", "--truststore", "--input", "a.jks", "--certificate-out", "c.pem", "--alias", "a"],
            vec!["keystore", "--truststore", "--input", "a.jks", "--certificate-out", "c.pem", "--key-password", "p"],
            vec!["keystore", "--input", "a.jks", "--certificate-out", "c.pem", "--private-key-out", "k.pem", "--password", "a", "--password-env", "B"],
            vec!["keystore", "--input", "a.jks", "--certificate-out", "c.pem", "--private-key-out", "k.pem", "--key-password", "a", "--key-password-file", "f"],
            vec!["keystore", "--input", "a.jks", "--input", "b.jks", "--certificate-out", "c.pem", "--private-key-out", "k.pem"],
            vec!["keystore", "--input", "a.jks", "--certificate-out", "c.pem", "--private-key-out", "k.pem", "--unknown"],
            vec!["keystore", "--input", "a.jks", "--certificate-out", "c.pem", "--private-key-out", "k.pem", "--password-env", ""],
            vec!["keystore", "--truststore=true", "--input", "a.jks", "--certificate-out", "c.pem"],
        ] {
            let error = parse_args(&args(&invalid)).unwrap_err();
            assert_eq!(error.code.name, "rtdb.source-import/usage", "{invalid:?}");
        }
    }

    #[test]
    fn password_source_debug_redacts_literal_passwords() {
        let source = PasswordSource::Literal(Zeroizing::new("super-secret-pass".into()));
        let formatted = format!("{source:?}");
        assert!(!formatted.contains("super-secret-pass"));
        assert!(formatted.contains("redacted"));
    }

    #[test]
    fn literal_password_starting_with_dashes_is_accepted_as_flag_value() {
        let parsed = parse_args(&args(&[
            "keystore",
            "--input",
            "a.jks",
            "--password",
            "--not-a-flag",
            "--certificate-out",
            "c.pem",
            "--private-key-out",
            "k.pem",
        ]))
        .unwrap();
        let Command::Keystore(cmd) = parsed else { panic!("expected keystore") };
        assert_eq!(
            cmd.store_password,
            Some(PasswordSource::Literal(Zeroizing::new("--not-a-flag".into())))
        );
    }

    #[test]
    fn resolve_password_strips_single_trailing_newline_and_never_echoes_non_utf8() {
        let dir = tempfile::tempdir().unwrap();
        let lf = dir.path().join("lf.pass");
        fs::write(&lf, b"secret-1\n").unwrap();
        assert_eq!(
            resolve_password(&PasswordSource::File(lf), |_| unreachable!())
                .unwrap()
                .as_str(),
            "secret-1"
        );

        let crlf = dir.path().join("crlf.pass");
        fs::write(&crlf, b"secret-2\r\n").unwrap();
        assert_eq!(
            resolve_password(&PasswordSource::File(crlf), |_| unreachable!())
                .unwrap()
                .as_str(),
            "secret-2"
        );

        let keep_spaces = dir.path().join("spaces.pass");
        fs::write(&keep_spaces, b"  padded  \n\n").unwrap();
        assert_eq!(
            resolve_password(&PasswordSource::File(keep_spaces), |_| unreachable!())
                .unwrap()
                .as_str(),
            "  padded  \n"
        );

        let non_utf8 = dir.path().join("bad.pass");
        fs::write(&non_utf8, [0xff, 0xfe, b's', b'e', b'c']).unwrap();
        let KeystoreFailure::Failed(error) = resolve_password(&PasswordSource::File(non_utf8), |_| unreachable!()).unwrap_err() else {
            panic!("a non-UTF-8 password file is a failed export, not a usage error");
        };
        assert_eq!(error.code.name, "rtdb.source-import/invalid-keystore");
        assert!(!error.message.as_deref().unwrap_or("").contains("sec"));

        let missing = resolve_password(&PasswordSource::Env("MISSING_VAR".into()), |_| {
            Err(env::VarError::NotPresent)
        })
        .unwrap_err();
        assert_eq!(missing.exit_code(), 2);
        assert_eq!(missing.anomaly().code.name, "rtdb.source-import/usage");
    }
}
