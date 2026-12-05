use rtdb_query_columnar::{Column, ordered_keys::NativeKeyKind};
use rtdb_value::{logical::{LogicalType, TimeUnit}, value::Value};

#[test]
fn arrow_wave4_native_sort_matches_scalar_order_for_index_key_families() {
    let mut cases = vec![
        vec![
            Value::F64(-0.0),
            Value::F64(0.0),
            Value::F64(f64::NAN),
            Value::F32(f32::NAN),
            Value::I64(9),
            Value::I64(9_007_199_254_740_992),
            Value::I64(9_007_199_254_740_993),
            Value::F64(9_007_199_254_740_992.0),
        ],
        vec![Value::U64(u64::MAX), Value::U64(1), Value::I64(i64::MIN)],
        vec![
            Value::DateDay(-1),
            Value::DateMilli(-1),
            Value::DateMilli(86_400_000),
        ],
        vec![Value::Bool(false), Value::Bool(true)],
        vec![Value::Uuid([0xff; 16]), Value::Uuid([0; 16])],
        vec![
            Value::Binary(vec![128]),
            Value::FixedSizeBinary(vec![127]),
            Value::Binary(vec![128, 0]),
        ],
    ];
    let units = [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond];
    for unit in units {
        for timezone in [None, Some("America/New_York".to_owned())] {
            cases.push([-7, 0, 7].map(|value| Value::Timestamp {
                value, unit, timezone: timezone.clone()
            }).to_vec());
        }
        cases.push([-7, 0, 7].map(|value| Value::Duration { value, unit }).to_vec());
    }
    cases.push(vec![Value::IntervalYearMonth(-1), Value::IntervalYearMonth(0), Value::IntervalYearMonth(12)]);
    cases.push(vec![
        Value::IntervalMonthDayNano { months: -1, days: 1, nanoseconds: i64::MAX },
        Value::IntervalMonthDayNano { months: 0, days: -1, nanoseconds: 0 },
    ]);
    for mut values in cases {
        values.push(Value::Null);
        let ty = LogicalType::join_all(&values.iter().map(Value::logical_type).collect::<Vec<_>>());
        let field = std::sync::Arc::new(rtdb_columnar::to_field("key", &ty).unwrap());
        let array = rtdb_columnar::copy_array(&ty, &values).unwrap();
        let column = Column::Arrow {
            array,
            field,
            logical: Some(ty.clone()),
        };
        let kind = NativeKeyKind::of(&ty).unwrap();
        assert!(kind.accepts(&column));
        for (left, left_value) in values.iter().enumerate() {
            for (right, right_value) in values.iter().enumerate() {
                for descending in [false, true] {
                    let expected = rtdb_expr::ordered_compare_in_timezone(
                        left_value,
                        right_value,
                        false,
                        "UTC",
                    )
                    .unwrap();
                    let expected = if descending
                        && !matches!(left_value, Value::Null)
                        && !matches!(right_value, Value::Null)
                    {
                        expected.reverse()
                    } else {
                        expected
                    };
                    assert_eq!(
                        kind.compare((&column, left), (&column, right), descending, false).unwrap(),
                        expected
                    );
                }
            }
        }
    }
}
