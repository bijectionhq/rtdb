use rtdb_lang::{FunctionCatalog, Resolved, ScalarId};

#[test]
fn xtql_predicates_share_the_sql_catalog() {
    let catalog = FunctionCatalog::builtins();
    for id in [ScalarId::PeriodContains, ScalarId::PeriodEquals, ScalarId::PeriodOverlaps,
        ScalarId::PeriodStrictlyContains, ScalarId::PeriodStrictlyOverlaps,
        ScalarId::PeriodPrecedes, ScalarId::PeriodStrictlyPrecedes, ScalarId::PeriodImmediatelyPrecedes,
        ScalarId::PeriodSucceeds, ScalarId::PeriodStrictlySucceeds, ScalarId::PeriodImmediatelySucceeds,
        ScalarId::PeriodLags, ScalarId::PeriodStrictlyLags, ScalarId::PeriodImmediatelyLags,
        ScalarId::PeriodLeads, ScalarId::PeriodStrictlyLeads, ScalarId::PeriodImmediatelyLeads,
    ] {
        let name = id.canonical_name();
        assert_eq!(catalog.resolve(name), Some(Resolved::Scalar(id)));
        assert_eq!(catalog.resolve(&format!("{name}?")), Some(Resolved::Scalar(id)));
    }
    for name in ["boolean?", "nil?", "number?", "integer?", "float?", "keyword?", "list?",
        "map?", "false?", "true?", "string?", "uuid?", "set?",
    ] {
        assert!(matches!(catalog.resolve(name), Some(Resolved::Scalar(_))), "{name}");
    }
}
