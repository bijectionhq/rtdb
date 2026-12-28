use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::documents::Documents;
use rtdb_tx_contract::values::SqlArguments;
use rtdb_tx_contract::transaction_api::submission::UserMetadata;
use {rtdb_value::error::AnomalyCategory, rtdb_storage_encoding::{ordered::StructFields, value::Value}};
use rtdb_storage_encoding::calendar::{CivilDate, DateUnit};

#[test]
fn transaction_object_owners_reject_wide_dates_before_durable_copying() {
    let memory = MemoryBudget::new(1 << 20);
    for unit in [DateUnit::Day, DateUnit::Millisecond] {
        let value = Value::calendar_date(CivilDate::MAX, unit);
        let document = StructFields::from([("d".into(), value.clone())]);
        for error in [
            Documents::new(vec![document.clone()], &memory).unwrap_err(),
            SqlArguments::from_rows(vec![vec![Value::list(vec![value])]], &memory).unwrap_err(),
            UserMetadata::new(Value::Struct(document), &memory).unwrap_err(),
        ] {
            assert_eq!(error.category(), AnomalyCategory::Incorrect);
            assert_eq!(error.code.name, "rtdb.value/date-out-of-range");
        }
        assert_eq!(memory.used_bytes(), 0);
    }
}
