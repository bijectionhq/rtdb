use std::sync::Arc;
use rtdb_plan::{ColumnId, Field, PatchDateTime, PatchEndpoint, Relation, RelationNode, Schema};
use {rtdb_storage_encoding::{
    calendar::CivilDate,
    instant_text::Instant,
    logical::{LogicalType as L, ScalarType as S, TimeUnit as U},
    value::Value as V,
    zone::ZoneId,
}, rtdb_value::timestamp::Timestamp};

fn instant_type() -> L {
    L::Scalar(S::Timestamp { unit: U::Microsecond, timezone: Some("UTC".into()) })
}

fn relation(from: PatchEndpoint, to: PatchEndpoint) -> rtdb_value::error::Result<Relation> {
    let mut fields = [
        L::Scalar(S::FixedSizeBinary(16)),
        instant_type(),
        instant_type().maybe(),
        L::Scalar(S::I64),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, data_type)| Field {
        id: ColumnId(index as u32),
        name: format!("c{index}"),
        qualifier: None,
        qualified_only: false,
        unnamed: false,
        data_type,
    })
    .collect::<Vec<_>>();
    let input = Arc::new(Relation::empty(Schema::new(fields.clone()).unwrap()));
    fields[3].data_type = fields[3].data_type.clone().maybe();
    Relation::new(
        Schema::new(fields).unwrap(),
        RelationNode::PatchGaps {
            input,
            iid: ColumnId(0),
            valid_from: ColumnId(1),
            valid_to: ColumnId(2),
            document: ColumnId(3),
            from,
            to,
        },
    )
}

#[test]
fn typed_patch_endpoints_reject_non_temporal_values_and_track_parameter_indices() {
    for endpoint in [
        PatchEndpoint::Default,
        PatchEndpoint::CurrentTime,
        PatchEndpoint::at_timestamp(Timestamp(0)),
        PatchEndpoint::At(PatchDateTime::from_date(CivilDate::from_epoch_day(0).unwrap())),
        PatchEndpoint::parameter(0),
    ] {
        relation(endpoint, endpoint).unwrap();
    }

    let parameterized = relation(PatchEndpoint::parameter(1), PatchEndpoint::parameter(3)).unwrap();
    assert_eq!(parameterized.parameter_indices().into_iter().collect::<Vec<_>>(), vec![1, 3]);

    for bad in [
        V::Null,
        V::Undefined,
        V::Bool(false),
        V::Utf8("2020-01-01Z".into()),
        V::I64(0),
        V::Time { value: 0, unit: U::Microsecond, bit_width: 64 },
    ] {
        assert_eq!(PatchDateTime::from_value(&bad).unwrap_err().code.name, "rtdb.plan/patch-endpoint");
    }

    let ts = PatchDateTime::from_instant(Instant::new(100, 0).unwrap());
    assert_eq!(ts.resolve(ZoneId::utc()).unwrap(), Instant::new(100, 0).unwrap());
}

#[test]
fn an_endpoint_that_no_microsecond_literal_holds_is_refused() {
    let seconds = i64::MAX / 1_000_000 + 1;
    for zone in [Some("UTC".to_owned()), None] {
        for value in [seconds, -seconds] {
            let far = V::timestamp(value, U::Second, zone.clone()).unwrap();
            let endpoint = PatchEndpoint::At(PatchDateTime::from_value(&far).unwrap());
            assert!(endpoint.to_expr(true).is_err(), "{far:?}");
        }
        let near = V::timestamp(seconds - 1, U::Second, zone.clone()).unwrap();
        let endpoint = PatchEndpoint::At(PatchDateTime::from_value(&near).unwrap());
        assert_eq!(endpoint.to_expr(true).unwrap(),
            rtdb_plan::Expr::Literal(V::timestamp((seconds - 1) * 1_000_000, U::Microsecond, zone).unwrap()));
    }
}

#[test]
fn endpoint_ticks_before_the_epoch_keep_the_fraction_in_the_previous_second() {
    for (unit, fraction) in [
        (U::Second, 0), (U::Millisecond, 999_000_000),
        (U::Microsecond, 999_999_000), (U::Nanosecond, 999_999_999),
    ] {
        for zone in [Some("UTC".to_owned()), None] {
            let value = V::timestamp(-1, unit, zone).unwrap();
            let at = PatchDateTime::from_value(&value).unwrap();
            assert_eq!(at.resolve(ZoneId::utc()).unwrap(), Instant::new(-1, fraction).unwrap());
        }
    }
}

#[test]
fn date_endpoints_use_the_narrowest_exact_representation() {
    use rtdb_plan::Expr;
    for day in [i32::MIN, i32::MAX] {
        assert_eq!(PatchDateTime::Date { epoch_day: i64::from(day) }.to_expr().unwrap(), Expr::Literal(V::DateDay(day)));
    }
    for day in [i64::from(i32::MIN) - 1, i64::from(i32::MAX) + 1] {
        assert_eq!(PatchDateTime::Date { epoch_day: day }.to_expr().unwrap(), Expr::Literal(V::DateMilli(day * 86_400_000)));
    }
    for epoch_day in [i64::MIN, i64::MAX] {
        assert!(PatchDateTime::Date { epoch_day }.to_expr().is_err());
    }
}

#[test]
fn only_the_omitted_upper_endpoint_reaches_the_end_of_time() {
    use rtdb_plan::{Expr, ScalarId};
    let now = Expr::call(ScalarId::CurrentTimestamp, vec![]).unwrap();
    assert_eq!(PatchEndpoint::Default.to_expr(true).unwrap(), now);
    assert_eq!(PatchEndpoint::CurrentTime.to_expr(true).unwrap(), now);
    assert_eq!(PatchEndpoint::CurrentTime.to_expr(false).unwrap(), now);
    assert_eq!(PatchEndpoint::Default.to_expr(false).unwrap(), Expr::Literal(V::instant(i64::MAX, U::Microsecond, "UTC")));
}
