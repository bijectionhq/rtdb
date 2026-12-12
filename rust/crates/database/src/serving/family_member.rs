//! An ordinary read against one settled member head, held under the ordinary answer lease.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_typed::{
    erase::binding::{self, SubjectScan},
    filter::{Keyset, Predicate},
    query::{Answer, Shape, effective_limit},
};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    hash::Digest,
    labels::{ProtectedRowUnreadable, ReaderScope, RowAccess},
};
use tokio_util::sync::CancellationToken;

use crate::{feeds::AdapterReadDelivery, serving::PlacedDatabase};

use rtdb_value::error::{Code, Kind, UnsupportedKind};

const PLACED: Code = Code::new(
    "typed.family-subject-scan.placed",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const CROSS_POOL: Code = Code::new(
    "typed.family-subject-scan.cross-pool",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);

/// How this request reached the member. A dormant read has already opened its checked,
/// read-only head without installing a seat.
#[derive(Clone, Copy)]
pub enum MemberRead {
    Writer,
    Dormant,
}

pub struct SubjectPage {
    pub ceiling: u64,
    pub units: Vec<Vec<u8>>,
    pub next: Option<Keyset>,
    pub edep_max: u64,
}

fn require_routes(
    scope: &ReaderScope,
    label: Option<&str>,
    places: &BTreeSet<Vec<u8>>,
    families: &BTreeSet<Vec<u8>>,
) -> Result<()> {
    match scope.for_table(label.is_some()) {
        RowAccess::All => Ok(()),
        RowAccess::Labels(labels)
            if label == Some("_place")
                && families.is_empty()
                && places.iter().all(|place| labels.contains(place)) =>
        {
            Ok(())
        }
        _ => Err(ProtectedRowUnreadable.into()),
    }
}

impl PlacedDatabase {
    /// Read live rows at the member's current cut while bounding issuance by its intake position.
    pub async fn family_subject_page(
        &self,
        source: MemberRead,
        scope: &ReaderScope,
        routes: &Predicate,
        subject: Digest,
        ceiling: Option<u64>,
        limit: u32,
        keyset: Option<Keyset>,
        cancellation: &CancellationToken,
    ) -> Result<(SubjectPage, Arc<dyn AdapterReadDelivery>)> {
        self.serve(async {
            cancellation
                .run_until_cancelled(async {
                    if matches!(source, MemberRead::Writer) {
                        self.handle().confirm_linearizable().await?;
                    }
                    let handle = &self.handle;
                    let admission = handle.admit_replica_read(ceiling).await?;
                    let capture = async {
                        match source {
                            MemberRead::Writer => handle.linearizable_head().await,
                            MemberRead::Dormant => handle
                                .writes
                                .replayed_head()
                                .await
                                .map(crate::read_capture::CapturedHead::from),
                        }
                    };
                    let (page, delivery) = handle
                        .protected_answer(
                            Arc::clone(&self.memory),
                            &admission,
                            capture,
                            None,
                            None,
                            |head, ctx| async move {
                                let storage = self.storage.with_read_context(&ctx);
                                let cut =
                                    crate::ordered_reads::adapter_read_cut(&head, &storage, None)
                                        .await?;
                                let position = cut.basis.position();
                                if head.shard_placement().registers_units() {
                                    return Err(Anomaly::from_code(
                                        PLACED,
                                        "A placed family member requires CU0-S",
                                    ));
                                }
                                let ceiling = ceiling.unwrap_or(position);
                                if ceiling > position {
                                    return Err(Anomaly::from_code(
                                        rtdb_writer::errors::INCOMPLETE,
                                        "The member has not reached its intake ceiling",
                                    ));
                                }
                                head.fold().meta.check_retained_version(Version(ceiling))?;
                                let table = binding::table().table_ref();
                                let visibility =
                                    crate::visibility::visibility_at_cut(&head, &table, cut.basis)
                                        .map(|column| column.column.as_str());
                                require_routes(
                                    scope,
                                    visibility,
                                    &routes.places,
                                    &routes.families,
                                )?;
                                let mut page = SubjectPage {
                                    ceiling,
                                    units: Vec::new(),
                                    next: None,
                                    edep_max: 0,
                                };
                                if head
                                    .fold()
                                    .meta
                                    .definition_at_version(&table, cut.basis.version())
                                    .is_none_or(|d| d.dropped)
                                {
                                    return Ok(page);
                                }
                                let scan = SubjectScan::new(
                                    routes.places.clone(),
                                    routes.families.clone(),
                                    subject,
                                    Version(ceiling),
                                )
                                .ok_or_else(|| {
                                    Anomaly::from_code(
                                        rtdb_typed::errors::INVALID_PREDICATE,
                                        "Invalid family binding selection",
                                    )
                                })?;
                                let mut query = scan.page(limit, keyset);
                                let register = head.census_register();
                                loop {
                                    let mut rows = crate::feeds::read_typed_at(
                                        &head,
                                        &storage,
                                        std::slice::from_ref(&query),
                                        cut,
                                        register.clone(),
                                        scope,
                                        None,
                                        false,
                                        None,
                                        &Default::default(),
                                    )
                                    .await?;
                                    page.edep_max = page.edep_max.max(rows.edep_max);
                                    let malformed = || {
                                        Anomaly::from_code(
                                            rtdb_typed::errors::INVALID_PREDICATE,
                                            "The binding section did not return an ordered page",
                                        )
                                    };
                                    let (rows, resume) =
                                        match rows.answers.pop().ok_or_else(malformed)?.answer {
                                            Answer::Rows { rows, resume } => {
                                                page.next = resume;
                                                (rows, None)
                                            }
                                            Answer::SectionRows { rows, resume } => {
                                                (rows, Some(resume))
                                            }
                                            _ => return Err(malformed()),
                                        };
                                    let Shape::Rows { order, .. } = &query.shape else {
                                        unreachable!()
                                    };
                                    for (row, _) in rows {
                                        let key = Keyset::of_page(
                                            order,
                                            &row,
                                            query.predicate.spans_places(),
                                            false,
                                        );
                                        let unit = binding::stored_unit(
                                            std::slice::from_ref(&row),
                                            cut.system_time.0,
                                            None,
                                        )
                                        .ok()
                                        .flatten()
                                        .ok_or_else(malformed)?;
                                        page.units.push(unit.bytes());
                                        if page.units.len() == effective_limit(limit) {
                                            // An exclusive row key remains usable at a fresher cut.
                                            page.next = Some(key);
                                            return Ok(page);
                                        }
                                    }
                                    let Some(resume) = resume else {
                                        return Ok(page);
                                    };
                                    query.section_after = Some(resume);
                                }
                            },
                        )
                        .await?;
                    Ok((page, delivery as Arc<dyn AdapterReadDelivery>))
                })
                .await
                .ok_or_else(|| {
                    Anomaly::from_code(
                        crate::errors::REQUEST_CANCELLED,
                        "The request was cancelled",
                    )
                })?
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::labels::LabelScope;

    #[test]
    fn protected_member_routes_refuse_instead_of_filtering_out_units() {
        let routes = BTreeSet::from([b"descendant".to_vec()]);
        let scope = |label: &[u8]| {
            ReaderScope::scoped(LabelScope {
                read: BTreeSet::from([label.to_vec()]),
                write: BTreeSet::new(),
            })
        };
        assert!(
            require_routes(
                &scope(b"descendant"),
                Some("_place"),
                &routes,
                &BTreeSet::new()
            )
            .is_ok()
        );
        assert!(
            require_routes(&scope(b"root"), Some("_place"), &routes, &BTreeSet::new()).is_err()
        );
        assert!(
            require_routes(
                &scope(b"descendant"),
                Some("_place"),
                &BTreeSet::new(),
                &routes
            )
            .is_err()
        );
        assert!(
            require_routes(
                &scope(b"descendant"),
                Some("other"),
                &routes,
                &BTreeSet::new()
            )
            .is_err()
        );
    }
}
