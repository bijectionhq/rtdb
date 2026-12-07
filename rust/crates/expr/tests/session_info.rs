mod common;

use rtdb_budget::memory::MemoryBudget;
use {rtdb_expr::{EvalContext, scalar_call}, rtdb_budget::allocation::AllocationScope as EvaluationScope};
use {rtdb_value::{logical::{LogicalType as L, ScalarType as S}, value::Value as V}, rtdb_budget::version::{runtime_version, runtime_revision}};

fn text(value: &str) -> V { V::Utf8(value.into()) }

#[test]
fn session_information_uses_reference_constants_and_actual_artifact_version() {
    let _test_env = common::TestEnv::utc();
    let context = _test_env.eval();
    for (name, expected) in [("current_user", "xtdb"), ("current_database", "xtdb"), ("current_schema", "public")] {
        assert_eq!(scalar_call(name, &[], &context).unwrap(), text(expected));
    }
    assert_eq!(scalar_call("current_schemas", &[V::Bool(false)], &context).unwrap(), V::list(vec![text("public")]));
    assert_eq!(scalar_call("current_schemas", &[V::Bool(true)], &context).unwrap(), V::list(vec![text("pg_catalog"), text("public")]));
    for (setting, expected) in [("server_version_num", "160000"), ("search_path", "public"), ("xtdb.version", runtime_version())] {
        assert_eq!(scalar_call("current_setting", &[text(setting)], &context).unwrap(), text(expected));
    }
    assert_eq!(scalar_call("version", &[], &context).unwrap(), text(&format!("PostgreSQL 16 (XTDB {})", runtime_version())));
    let expected = match runtime_revision() { Some(revision) => format!("XTDB @ {} [{revision}]", runtime_version()), None => format!("XTDB @ {}", runtime_version()) };
    assert_eq!(scalar_call("xt.version", &[], &context).unwrap(), text(&expected));
}

#[test]
fn session_information_preserves_null_dispatch_and_setting_diagnostics() {
    for name in ["current_schemas", "current_setting"] {
        assert_eq!(scalar_call(name, &[V::Null], &common::TestEnv::utc().eval()).unwrap(), V::Null);
        assert_eq!(rtdb_plan::FunctionId::from(name).signature(&[L::Null]).unwrap(), L::Null);
        assert!(rtdb_plan::FunctionId::from(name).signature(&[L::Scalar(S::I64)]).is_err());
        assert!(rtdb_plan::FunctionId::from(name).signature(&[]).is_err());
    }
    let error = scalar_call("current_setting", &[text("SEARCH_PATH")], &common::TestEnv::utc().eval()).unwrap_err();
    assert_eq!(error.code, "xtdb.expression/unsupported-setting");
    assert_eq!(error.context["setting-name"], "SEARCH_PATH");
}

#[test]
fn session_information_cannot_allocate_outside_a_small_scope() {
    let budget = MemoryBudget::new(4096);
    let allocation = EvaluationScope::new(&budget).unwrap();
    let _test_env = common::TestEnv::utc();
    let context = _test_env.eval_with_scope(&allocation);
    for (name, args) in [("current_user", vec![]), ("current_schemas", vec![V::Bool(true)]), ("version", vec![])] {
        assert!(scalar_call(name, &args, &context).is_err());
    }
}
