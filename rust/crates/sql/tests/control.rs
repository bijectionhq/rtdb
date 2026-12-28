use rtdb_schema_vocab::copy_format::CopyFormat;
use rtdb_schema_vocab::control_modes::CommitMode;
use rtdb_plan::{ControlAccessOptions, ControlStatement, ControlValue, Expr, ResetTarget};
use rtdb_sql::{ExecutableSyntax, ExtendedStatement, PrepareOptions, SqlPrepareChild, parse_admitted_control_in, parse_extended_statement, parse_statement_batch};
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}, rtdb_budget::memory::MemoryBudget};

fn parse(source: &str) -> ControlStatement { parse_control(source, &PrepareOptions::default()).unwrap().unwrap() }

#[test]
fn omitted_modes_and_discard_targets_survive_control_binding() {
    use rtdb_schema_vocab::control_modes::{AccessMode, DiscardTarget};
    assert_eq!(parse("COMMIT"), ControlStatement::Commit(None));
    for (clause, access) in [
        ("ISOLATION LEVEL SERIALIZABLE", None),
        ("READ ONLY", Some(AccessMode::ReadOnly)),
        ("READ WRITE", Some(AccessMode::ReadWrite)),
    ] {
        let statement = format!("SET SESSION CHARACTERISTICS AS TRANSACTION {clause}");
        assert_eq!(parse(&statement), ControlStatement::SetSessionCharacteristics(access));
    }
    for (word, target) in [
        ("TEMP", DiscardTarget::Temporary),
        ("TEMPORARY", DiscardTarget::Temporary),
        ("PLANS", DiscardTarget::Plans),
        ("SEQUENCES", DiscardTarget::Sequences),
        ("ALL", DiscardTarget::All),
    ] {
        assert_eq!(parse(&format!("DISCARD {word}")), ControlStatement::Discard(target));
    }
}

#[test]
fn sql_parser_begin_with_preserves_defaults_parameters_and_access_specific_options() {
    let ControlStatement::Begin(options) = parse("BEGIN READ ONLY WITH (CLOCK_TIME = ?, SNAPSHOT_TOKEN DEFAULT, TIME ZONE 'Europe/Paris', AWAIT_TOKEN $3)") else { panic!() };
    assert!(matches!(options.timezone, Some(ControlValue::Expression(Expr::Literal(Value::Utf8(ref value)))) if value == "Europe/Paris"));
    let Some(ControlAccessOptions::ReadOnly(options)) = options.access else { panic!() };
    assert!(matches!(options.snapshot_token, Some(ControlValue::Default)));
    assert!(matches!(options.clock_time, Some(ControlValue::Expression(Expr::Parameter { index: 0, .. }))));
    assert!(matches!(options.await_token, Some(ControlValue::Expression(Expr::Parameter { index: 2, .. }))));
    assert!(options.snapshot_time.is_none());
    assert!(parse_control("BEGIN READ ONLY, SYSTEM_TIME '2024-01-01'", &Default::default()).is_err());
    assert!(parse_control("BEGIN SYSTEM_TIME '2024-01-01'", &Default::default()).is_err());
}

#[test]
fn transaction_options_keep_source_positions_before_the_last_value_wins() {
    let grouped = parse("BEGIN READ ONLY WITH (TIME ZONE ?, SNAPSHOT_TIME ?, TIMEZONE ?, CLOCK_TIME ?)");
    assert_eq!(grouped, parse("BEGIN READ ONLY, TIMEZONE ?, SNAPSHOT_TIME ?, TIME ZONE ?, CLOCK_TIME ?"));
    let ControlStatement::Begin(options) = grouped else { panic!() };
    assert!(matches!(options.timezone, Some(ControlValue::Expression(Expr::Parameter { index: 2, .. }))));
    let Some(ControlAccessOptions::ReadOnly(read)) = options.access else { panic!() };
    assert!(matches!(read.snapshot_time, Some(ControlValue::Expression(Expr::Parameter { index: 1, .. }))));
    assert!(matches!(read.clock_time, Some(ControlValue::Expression(Expr::Parameter { index: 3, .. }))));
    assert!(read.snapshot_token.is_none());
    assert!(parse_control("BEGIN READ ONLY WITH (TIME ?)", &Default::default()).is_err());
    assert!(parse_control("BEGIN READ WRITE WITH (ASYNC ?, ASYNC TRUE)", &Default::default()).is_err());
}

#[test]
fn set_clock_time_is_its_own_control_statement() {
    assert!(matches!(
        parse("SET CLOCK_TIME = TIMESTAMP '2027-01-15T00:00:00Z'"),
        ControlStatement::SetClockTime(ControlValue::TimestampLiteral(_))
    ));
    assert_eq!(parse("SET CLOCK_TIME = DEFAULT"), ControlStatement::SetClockTime(ControlValue::Default));
    assert_eq!(parse("RESET CLOCK_TIME"), ControlStatement::SetClockTime(ControlValue::Default));
    assert!(parse_control("SET bijection.at = TIMESTAMP '2027-01-15T00:00:00Z'", &Default::default()).is_err());
}

#[test]
fn sql_parser_start_transaction_and_set_transaction_share_characteristics() {
    let ControlStatement::Begin(begin) = parse("START TRANSACTION SYSTEM_TIME ?, READ WRITE, ASYNC TRUE, TIMEZONE DEFAULT") else { panic!() };
    let ControlStatement::SetTransaction(set) = parse("SET TRANSACTION SYSTEM_TIME ?, READ WRITE, ASYNC TRUE, TIMEZONE DEFAULT") else { panic!() };
    assert_eq!(begin, set);
    assert_eq!(parse("COMMIT ASYNC"), ControlStatement::Commit(Some(CommitMode::Async)));
    assert_eq!(parse("COMMIT SYNC"), ControlStatement::Commit(Some(CommitMode::Sync)));
    assert!(parse_control("SET TRANSACTION READ WRITE, ASYNC ?", &Default::default()).is_err());
}

#[test]
fn control_grammar_is_shared_by_bare_commands_and_prepared_children() {
    let memory = MemoryBudget::new(1 << 20);
    let options = PrepareOptions::default();
    for source in [
        "BEGIN TRANSACTION READ ONLY WITH (,, CLOCK_TIME = ?,)",
        "START TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ WRITE WITH (ASYNC OFF)",
        "SET TRANSACTION AWAIT_TOKEN = ?, READ ONLY, TIMEZONE DEFAULT",
        "SET SESSION TIME ZONE ?",
        "SET TIMEZONE TO 'UTC'",
        "SHOW TRANSACTION ISOLATION LEVEL",
        "SHOW \"MiXeD-Parameter\"",
        "SHOW \"Clock_Time\"",
        "SHOW \"Snapshot_Token\"",
        "SHOW \"TimeZone\"",
        "COMMIT SYNC",
        "ROLLBACK",
        "CLOSE ALL",
        "unlisten *",
    ] {
        let command = parse(source);
        let admitted = parse_admitted_control_in(source, &options, &memory).unwrap().unwrap();
        assert_eq!(admitted.statement(), &command, "{source}");

        let prepared = format!("PREPARE p AS {source}");
        let batch = parse_statement_batch(&prepared, &memory).unwrap().next().unwrap();
        let ExecutableSyntax::Control(simple) = batch.command else { panic!("{source}"); };
        assert_eq!(simple.bind(&options).unwrap(), command, "{source}");

        let ExtendedStatement::Prepare(extended) = parse_extended_statement(&prepared, &memory).unwrap().statement else { panic!("{source}"); };
        let SqlPrepareChild::Command { syntax: ExecutableSyntax::Control(child), .. } = extended.child(&memory).unwrap() else { panic!("{source}"); };
        assert_eq!(child.bind(&options).unwrap(), command, "{source}");
    }
}

#[test]
fn malformed_controls_are_rejected_by_the_sql_parser() {
    let memory = MemoryBudget::new(1 << 20);
    for source in [
        "END", "ABORT", "BEGIN WORK", "BEGIN TRAN", "BEGIN DEFERRED", "COMMIT WORK", "ROLLBACK WORK",
        "COMMIT AND NO CHAIN", "ROLLBACK AND NO CHAIN",
        "BEGIN READ ONLY,", "BEGIN ISOLATION LEVEL SERIALIZABLE,", "BEGIN READ ONLY WITH (),",
        "BEGIN READ WRITE WITH (\"metadata\" NULL)", "BEGIN READ ONLY, \"TIMEZONE\" 'UTC'",
        "SET TRANSACTION", "SET TRANSACTION READ ONLY WITH ()", "SET TIME ZONE = 'UTC'", "SET TIME ZONE TO 'UTC'",
        "SET LOCAL foo = 'bar'", "SET \"time\" ZONE 'UTC'", "SHOW", "SHOW a b c",
        "CLOSE", "CLOSE one_cursor", "UNLISTEN", "UNLISTEN one_channel", "LISTEN one_channel", "NOTIFY one_channel",
    ] {
        let prepared = format!("PREPARE p AS {source}");
        assert_eq!(rtdb_sql::parse_in(source, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap_err().code.name, "rtdb.sql/sql-error", "{source}");
        assert_eq!(parse_statement_batch(source, &memory).unwrap_err().code.name, "rtdb.sql/sql-error", "{source}");
        assert_eq!(parse_statement_batch(&prepared, &memory).unwrap_err().code.name, "rtdb.sql/sql-error", "{source}");
        assert_eq!(parse_extended_statement(&prepared, &memory).unwrap_err().code.name, "rtdb.sql/sql-error", "{source}");
    }
}

#[test]
fn invalid_control_operands_are_refused_when_the_control_is_lowered() {
    let memory = MemoryBudget::new(1 << 20);
    for source in [
        "START TRANSACTION READ ONLY, READ WRITE",
        "BEGIN READ ONLY WITH (), TIMEZONE 'UTC'",
        "BEGIN TIMEZONE 'UTC', READ ONLY WITH ()",
        "BEGIN READ ONLY WITH (), READ WRITE",
        "BEGIN READ ONLY WITH (SYSTEM_TIME DEFAULT)",
        "SET TIMEZONE = ?",
    ] {
        let prepared = format!("PREPARE p AS {source}");
        assert!(rtdb_sql::parse_in(source, &rtdb_xtql::Xtql, &memory).is_ok(), "{source}");
        assert_eq!(parse_control(source, &PrepareOptions::default()).unwrap_err().code.name, "rtdb.sql/sql-error", "{source}");
        assert_eq!(parse_statement_batch(source, &memory).unwrap_err().code.name, "rtdb.sql/sql-error", "{source}");
        assert_eq!(parse_statement_batch(&prepared, &memory).unwrap_err().code.name, "rtdb.sql/sql-error", "{source}");
        assert_eq!(parse_extended_statement(&prepared, &memory).unwrap_err().code.name, "rtdb.sql/sql-error", "{source}");
    }
}

#[test]
fn repeated_with_groups_take_the_last_access_options_and_keep_the_last_zone() {
    let control = parse("BEGIN READ ONLY WITH (SNAPSHOT_TIME DEFAULT, TIMEZONE 'Europe/Paris'), \
        ISOLATION LEVEL READ COMMITTED, READ WRITE WITH (ASYNC TRUE), READ ONLY WITH ()");
    let ControlStatement::Begin(options) = control else { panic!(); };
    assert_eq!(options.timezone, Some(ControlValue::Expression(Expr::Literal(Value::Utf8("Europe/Paris".into())))));
    assert_eq!(options.access, Some(ControlAccessOptions::ReadOnly(Default::default())));
}

#[test]
fn session_parameter_names_fold_case_and_preserve_punctuation() {
    assert_eq!(parse("SET \"MiXeD-Parameter\" TO 'x'"), ControlStatement::SetParameter {
        name: "mixed-parameter".into(), value: Expr::Literal(Value::Utf8("x".into())),
    });
    assert_eq!(parse("SHOW \"MIXED-Parameter\""), ControlStatement::Show { name: "mixed-parameter".into() });
    assert!(matches!(parse("SET ROLE = 'x'"), ControlStatement::SetParameter { name, .. } if name == "role"));
    assert!(matches!(parse("SET TIMEZONE = 'UTC'"), ControlStatement::SetParameter { name, .. } if name == "timezone"));
}

#[test]
fn show_quoted_identifiers_use_the_session_parameter_production() {
    for (source, name) in [("SHOW \"Clock_Time\"", "clock_time"), ("SHOW \"Snapshot_Token\"", "snapshot_token"), ("SHOW \"TimeZone\"", "timezone")] {
        let command = parse(source);
        assert_eq!(command, ControlStatement::ShowSessionParameter { name: name.into() });
        assert!(command.is_show());
        assert!(!command.requires_read_transaction());
    }
    for source in ["SHOW CLOCK_TIME", "SHOW SNAPSHOT_TOKEN", "SHOW TIMEZONE"] {
        assert!(parse(source).requires_read_transaction(), "{source}");
    }
}

#[test]
fn sql_parser_prepare_retains_original_inner_sql_and_execute_parameter_positions() {
    assert_eq!(parse("PREPARE \"X\" AS SELECT 'a;b', ?"), ControlStatement::Prepare { name: "X".into(), source: "SELECT 'a;b', ?".into() });
    let ControlStatement::Execute { name, arguments } = parse("EXECUTE \"X\" (1 + 2, $4)") else { panic!() };
    assert_eq!(name, "X"); assert_eq!(arguments.len(), 2);
    assert!(matches!(arguments[1], Expr::Parameter { index: 3, .. }));
    assert!(parse_control("EXECUTE x()", &Default::default()).is_err());
    assert!(parse_control("SHOW timezone; ROLLBACK", &Default::default()).is_err());
}

#[test]
fn sql_parser_copy_and_show_are_shared_typed_controls() {
    let ControlStatement::CopyIn { table, format } = parse("COPY foo.bar FROM STDIN WITH (FORMAT = 'arrow-stream')") else { panic!() };
    assert_eq!(table.iter().map(|name| name.normalized()).collect::<Vec<_>>(), ["foo", "bar"]);
    assert_eq!(format, Some(CopyFormat::ArrowStream));
    assert_eq!(parse_control("ATTACH DATABASE \"MyDb\" WITH 'log: !InMemory'", &Default::default()).unwrap(), None, "ATTACH DATABASE is not a control statement");
    assert_eq!(parse_control("DETACH DATABASE \"MyDb\"", &Default::default()).unwrap(), None, "DETACH DATABASE is not a control statement");
    assert!(parse("SHOW TIME ZONE").requires_read_transaction());
    assert!(!parse("SHOW latest_submitted_tx").requires_read_transaction());
    assert_eq!(parse_control("SELECT 1", &Default::default()).unwrap(), None);
}

#[test]
fn copy_uses_control_character_string_bodies() {
    for literal in ["'arrow-stream'", "$$arrow-stream$$", "$fmt$arrow-stream$fmt$", "E'arrow-stream'", "e'arrow-stream'"] {
        let ControlStatement::CopyIn { format, .. } = parse(&format!("COPY docs FROM STDIN WITH (FORMAT {literal})")) else { panic!() };
        assert_eq!(format, Some(CopyFormat::ArrowStream));
    }
    let ControlStatement::CopyIn { format, .. } = parse(r"COPY docs FROM STDIN WITH (FORMAT E'arrow\x2dstream')") else { panic!() };
    assert_eq!(format, None);
}

#[test]
fn copy_classification_uses_the_first_case_sensitive_format_and_retains_missing_formats() {
    for options in [" WITH ()", " WITH (,,,)", " WITH (FORMAT 'unknown')", " WITH (FORMAT 'ARROW-STREAM')", " WITH (FORMAT 'unknown', FORMAT 'arrow-stream')"] {
        let ControlStatement::CopyIn { format, .. } = parse(&format!("COPY docs FROM STDIN{options}")) else { panic!() };
        assert_eq!(format, None, "{options}");
    }
    for options in ["FORMAT 'arrow-file', FORMAT 'arrow-stream'", ", FORMAT 'arrow-file',, FORMAT 'unknown',", "FORMAT $fmt$arrow-file$fmt$, FORMAT E'ARROW-STREAM'"] {
        let ControlStatement::CopyIn { format, .. } = parse(&format!("COPY docs FROM STDIN WITH ({options})")) else { panic!() };
        assert_eq!(format, Some(CopyFormat::ArrowFile), "{options}");
    }
    for options in ["FORMAT 'arrow-stream', FORMAT 1", "FORMAT 'arrow-stream', UNKNOWN 'x'", "FORMAT 'arrow-stream' FORMAT 'arrow-file'"] {
        assert!(parse_control(&format!("COPY docs FROM STDIN WITH ({options})"), &PrepareOptions::default()).is_err(), "{options}");
    }
    assert!(parse_control("COPY docs FROM STDIN", &PrepareOptions::default()).is_err());
}

#[test]
fn later_copy_format_bodies_do_not_replace_or_redecode_the_first_option() {
    for first in ["arrow-file", "unknown"] {
        let source = format!("COPY docs FROM STDIN WITH (FORMAT '{first}'{})", r", FORMAT E'\x41'".repeat(16_384));
        let ControlStatement::CopyIn { format, .. } = parse(&source) else { panic!() };
        assert_eq!(format, if first == "arrow-file" { Some(CopyFormat::ArrowFile) } else { None });
    }
}

#[test]
fn sql_parser_session_literals_and_typed_control_parameters() {
    assert_eq!(parse("SET standard_conforming_strings TO ON"), ControlStatement::SetParameter { name: "standard_conforming_strings".into(), value: Expr::Literal(Value::Bool(true)) });
    assert!(parse_control("SET application_name = ?", &Default::default()).is_err());
    let options = PrepareOptions { parameter_types: [(0, LogicalType::Scalar(ScalarType::Utf8))].into(), ..Default::default() };
    let Some(ControlStatement::SetTimeZone(Expr::Parameter { index: 0, data_type })) = parse_control("SET TIME ZONE ?", &options).unwrap() else { panic!() };
    assert_eq!(data_type, LogicalType::Scalar(ScalarType::Utf8));
}

#[test]
fn a_statement_about_the_user_of_the_session_is_a_setting_that_the_session_judges() {
    let set = |name: &str, user: &str| ControlStatement::SetParameter { name: name.into(), value: Expr::Literal(Value::Utf8(user.into())) };
    for (source, expected) in [
        ("SET ROLE NONE", set("role", "none")),
        ("SET ROLE DEFAULT", set("role", "default")),
        ("SET SESSION ROLE Reader", set("role", "reader")),
        ("SET ROLE \"Reader\"", set("role", "Reader")),
        ("SET ROLE 'Reader'", set("role", "Reader")),
        ("SET SESSION AUTHORIZATION DEFAULT", set("session_authorization", "default")),
        ("SET SESSION AUTHORIZATION reader", set("session_authorization", "reader")),
        ("RESET ROLE", ControlStatement::Reset(ResetTarget::Setting("role".into()))),
        ("RESET SESSION AUTHORIZATION", ControlStatement::Reset(ResetTarget::Setting("session_authorization".into()))),
        ("RESET ALL", ControlStatement::Reset(ResetTarget::All)),
        ("RESET TIME ZONE", ControlStatement::Reset(ResetTarget::Setting("timezone".into()))),
        ("RESET Search_Path", ControlStatement::Reset(ResetTarget::Setting("search_path".into()))),
        ("SET search_path TO DEFAULT", ControlStatement::Reset(ResetTarget::Setting("search_path".into()))),
    ] {
        assert_eq!(parse(source), expected, "{source}");
        assert_eq!(parse(&format!("PREPARE p AS {source}")), ControlStatement::Prepare { name: "p".into(), source: source.into() });
    }
    for source in ["RESET", "RESET AWAIT_TOKEN", "RESET ROLE reader", "SET SESSION AUTHORIZATION", "RESET SESSION"] {
        assert_eq!(parse_control(source, &Default::default()).unwrap_err().code.name, "rtdb.sql/sql-error", "{source}");
    }
}

#[test]
fn session_literals_admit_the_contiguous_binary_string_form() {
    assert_eq!(parse("SET binary_value = X('00FF')"), ControlStatement::SetParameter {
        name: "binary_value".into(), value: Expr::Literal(Value::Binary(vec![0, 255])),
    });
    for source in ["SET binary_value = X'00FF'", "SET binary_value = X ('00FF')", "SET binary_value = X('00FF' )", "SET binary_value = (X('00FF'))"] {
        assert_eq!(parse_control(source, &Default::default()).unwrap_err().code.name, "rtdb.sql/sql-error", "{source}");
    }
}

#[test]
fn control_names_follow_the_reference_identifier_rule() {
    for source in ["SHOW ALL", "SHOW where", "SET ALL = 1", "SET SESSION AWAIT_TOKEN = 'x'", "SET ROLE ALL", "COPY order FROM STDIN WITH ()", "SET x = X'00'"] {
        let error = parse_control(source, &PrepareOptions::default()).expect_err(source);
        assert_eq!(error.code.name, "rtdb.sql/sql-error", "{source}");
    }
    let memory = MemoryBudget::new(1 << 20);
    assert_eq!(parse_statement_batch("DETACH DATABASE from", &memory).unwrap_err().code.name, "rtdb.sql/sql-error");
    assert_eq!(parse("SHOW TRANSACTION ISOLATION LEVEL"), ControlStatement::ShowTransactionIsolationLevel);
    assert!(parse("SHOW TRANSACTION ISOLATION LEVEL").requires_read_transaction());
    assert!(!parse("SHOW transaction_isolation").requires_read_transaction());
    for (source, name) in [("SHOW \"all\"", "all"), ("SHOW \"time\"", "time"), ("SHOW transaction_isolation", "transaction_isolation"), ("SHOW AWAIT_TOKEN", "await_token"),
        ("SHOW snapshot_token", "snapshot_token"), ("SHOW CLOCK_TIME", "clock_time"), ("SHOW TIME ZONE", "timezone"), ("SHOW database", "database")] {
        assert_eq!(parse(source), ControlStatement::Show { name: name.into() }, "{source}");
    }
    assert_eq!(parse("SET LOCAL TIME ZONE 'Europe/Paris'"), parse("SET TRANSACTION TIME ZONE 'Europe/Paris'"));
    for source in ["SET TIME ZONE DEFAULT", "SET TIME ZONE LOCAL", "SET SESSION TIME ZONE LOCAL", "SET TIMEZONE LOCAL", "RESET TIME ZONE"] {
        assert_eq!(parse(source), ControlStatement::Reset(rtdb_plan::ResetTarget::Setting("timezone".into())), "{source}");
    }
    for source in ["SET LOCAL TIME ZONE DEFAULT", "SET LOCAL TIME ZONE LOCAL"] {
        assert_eq!(parse_control(source, &Default::default()).unwrap_err().code.name, "rtdb.sql/sql-error", "{source}");
    }
    assert!(matches!(parse("SET AWAIT_TOKEN = 'x'"), ControlStatement::SetAwaitToken(_)));
}

fn parse_control(source: &str, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<Option<rtdb_plan::ControlStatement>> {
    rtdb_sql::parse_control_in(source, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
