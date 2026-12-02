use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use rtdb_columnar::MemoryBudget;
use rtdb_index::branches::{
    BranchCut, BranchEffect, BranchEvent, BranchIndex, BranchTable, RowImage, Visibility,
    WrittenVersion,
};
use rtdb_query::{
    CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions, branch_snapshot,
};
use rtdb_sql::PrepareOptions;
use rtdb_storage::{cache::BufferPool, object_store::MemoryStore};
use rtdb_types::{
    EntityId, Interval, Result, StructFields, TableRef, Timestamp, Value,
    rtdb_v1::{At, Basis, LabelScope, Layer, MAIN_BRANCH},
};
use tokio_util::sync::CancellationToken;

fn history(include_hidden: bool) -> Result<BranchIndex> {
    let incarnation = [1; 16];
    let table = TableRef::new("public", "docs");
    let mut index = BranchIndex::new(incarnation);
    let cut = |position| BranchCut {
        basis: Basis::new(incarnation, position),
        system_time: Timestamp(position as i64),
    };
    index.advance(cut(1))?;
    index.apply(BranchEffect::Declare {
        table: table.clone(),
        definition: BranchTable {
            generation: 1,
            visibility: Some(Visibility {
                column: "label".into(),
            }),
            ..BranchTable::default()
        },
    })?;
    let mut rows = vec![(1, 1, "audit report", 1)];
    if include_hidden {
        rows.push((2, 2, "report report report", 0));
    }
    for (id, label, body, divisor) in rows {
        let cut = cut(id as u64 + 1);
        index.advance(cut)?;
        index.apply(BranchEffect::Write {
            branch: MAIN_BRANCH.into(),
            table: table.clone(),
            event: BranchEvent {
                cut,
                id: EntityId::Integer(id),
                valid: Interval::ALL,
                image: Some(Arc::new(RowImage {
                    cells: StructFields::from([
                        ("_id".into(), Value::I64(id)),
                        ("label".into(), Value::Binary(vec![label])),
                        ("body".into(), Value::Utf8(body.into())),
                        ("divisor".into(), Value::I64(divisor)),
                    ]),
                    expires_at: None,
                    custody_group: None,
                    custody_payload: None,
                })),
                written: WrittenVersion::Branch,
            },
        })?;
    }
    Ok(index)
}

async fn query(
    index: &BranchIndex,
    labels: impl IntoIterator<Item = u8>,
    sql: &str,
) -> Result<Vec<Vec<Value>>> {
    let memory = MemoryBudget::new(1 << 24);
    let scope = LabelScope {
        read: labels
            .into_iter()
            .map(|label| vec![label])
            .collect::<BTreeSet<_>>(),
        ..LabelScope::default()
    };
    let projected = index.project_main_visibility(&scope)?;
    let now = projected.index().head().system_time;
    let view = projected
        .index()
        .view(MAIN_BRANCH, At::Latest, Layer::Merged, now)?;
    let partitions = vec![branch_snapshot(&view, &memory)?];
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20));
    let catalog = CatalogSnapshot::new(
        "xtdb",
        BTreeMap::from([(
            "xtdb".into(),
            DatabaseSnapshot {
                partitions,
                storage,
            },
        )]),
        false,
    )?;
    let prepared = rtdb_sql::prepare_in(sql, &catalog, &PrepareOptions::default(), &memory)?;
    let context = QueryContext::new(
        catalog,
        Arc::clone(&memory),
        now,
        "UTC",
        QueryOptions::default(),
        &CancellationToken::new(),
    )?;
    let mut cursor = PreparedQuery::from_prepared(prepared, &memory)?
        .execute(context, Vec::new())
        .await?;
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await? {
        let batch = page.batch();
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .schema_ref()
                    .fields()
                    .iter()
                    .zip(batch.columns())
                    .map(|(field, array)| rtdb_columnar::read_value(field, array.as_ref(), row))
                    .collect::<Result<Vec<_>>>()?,
            );
        }
    }
    Ok(rows)
}

#[tokio::test]
async fn label_visibility_precedes_ranking_and_expression_errors() -> Result<()> {
    let visible = history(false)?;
    let mixed = history(true)?;
    let rank = "SELECT _id, SEARCH_SCORE(body, 'report') AS score FROM docs \
        WHERE MATCH(body, 'report') ORDER BY score DESC, _id LIMIT 1";
    let public = query(&visible, [1], rank).await?;
    assert!(
        matches!(public.as_slice(), [row] if row[0] == Value::I64(1) && matches!(row[1], Value::F64(score) if score > 0.0))
    );
    assert_eq!(query(&mixed, [1], rank).await?, public);
    assert_eq!(query(&mixed, [1, 2], rank).await?[0][0], Value::I64(2));

    let divide = "SELECT _id, 100 / divisor FROM docs ORDER BY _id";
    let public = query(&visible, [1], divide).await?;
    assert_eq!(query(&mixed, [1], divide).await?, public);
    assert_eq!(
        query(&mixed, [1, 2], divide).await.unwrap_err().code,
        "xtdb.expression/division-by-zero"
    );
    Ok(())
}
