use std::sync::Arc;

use rtdb_columnar::{ColumnReader, EntityIdRef};
use rtdb_query::QueryContext;
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, Interval, Result, Timestamp, Value};

use super::{OwnedRangeWitness, OwnedReadSession, historical_owned_read, lifetime_read_unavailable};

pub struct OwnedPathReader<'a> {
    pub(super) held: &'a OwnedReadSession,
}

pub struct HeldSpatialRange {
    held_context: std::sync::Weak<QueryContext>,
    matches: rtdb_spatial::PreparedRange,
}

pub struct HeldSpatialProbe {
    held_context: std::sync::Weak<QueryContext>,
    matches: rtdb_spatial::PreparedProbe,
}

pub struct HeldSpatialNearest {
    held_context: std::sync::Weak<QueryContext>,
    ranking: rtdb_spatial::PreparedNearest,
}

impl OwnedPathReader<'_> {
    /// Computes the visible corpus of one covered clear-text path at this read's cut.
    #[cfg(feature = "search")]
    pub async fn search_corpus(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation, query: &str,
    ) -> Result<rtdb_text::Corpus> {
        self.held.admit_read().await?;
        let relation_context = self.held.relation_context(relation)?;
        let corpus = rtdb_types::boxed(|| self.held.context.reading(rtdb_search::owned_corpus(relation_context, &self.held.owner, relation, path, query))).await?;
        self.held.check_relation(relation)?;
        Ok(corpus)
    }

    /// Ranks a covered clear-text query at this read's cut and validates its full identities.
    #[cfg(feature = "search")]
    pub async fn ranked_search(
        &self, partitions: &[(rtdb_types::OwnedRelation, rtdb_types::OwnedRelation)], query: &str, limit: usize, observe: bool,
    ) -> Result<(Vec<rtdb_search::OwnedSearchHit>, Vec<OwnedRangeWitness>)> {
        let (page, witnesses) = rtdb_types::boxed(|| self.ranked_search_page(partitions, query, 0, limit, observe)).await?;
        Ok((page.hits, witnesses))
    }

    /// Ranks an exact bounded window and observes the same held population once.
    #[cfg(feature = "search")]
    pub async fn ranked_search_page(
        &self, partitions: &[(rtdb_types::OwnedRelation, rtdb_types::OwnedRelation)], query: &str,
        offset: usize, limit: usize, observe: bool,
    ) -> Result<(rtdb_search::OwnedSearchPage, Vec<OwnedRangeWitness>)> {
        rtdb_types::boxed(|| self.ranked_search_with_overlay(partitions, query, offset, limit, observe, None, None)).await
    }

    #[cfg(feature = "search")]
    pub async fn ranked_search_with_overlay(
        &self, partitions: &[(rtdb_types::OwnedRelation, rtdb_types::OwnedRelation)], query: &str,
        offset: usize, limit: usize, observe: bool, valid: Option<Timestamp>, overlay: Option<rtdb_search::HeldTextCorpus>,
    ) -> Result<(rtdb_search::OwnedSearchPage, Vec<OwnedRangeWitness>)> {
        let (batch, witnesses) = rtdb_types::boxed(|| self.ranked_search_batch(partitions, query, offset, limit, observe, valid, overlay)).await?;
        Ok((batch.into_page()?, witnesses))
    }

    /// The analyzer of the declared search paths a held search ranks, for building its staged overlay.
    #[cfg(feature = "search")]
    pub async fn search_analyzer(
        &self, partitions: &[(rtdb_types::OwnedRelation, rtdb_types::OwnedRelation)],
    ) -> Result<rtdb_text::Analyzer> {
        self.held.admit_read().await?;
        let work = rtdb_search::owned_search_analyzer(
            self.held.guard_context(Arc::clone(&self.held.context), partitions.iter().map(|(relation, _)| relation))?, &self.held.owner, partitions,
        );
        let analyzer = self.held.context.reading(work).await?;
        self.held.check_relations(partitions.iter().map(|(relation, _)| relation))?;
        Ok(analyzer)
    }

    #[cfg(feature = "search")]
    pub async fn ranked_search_batch(
        &self, partitions: &[(rtdb_types::OwnedRelation, rtdb_types::OwnedRelation)], query: &str,
        offset: usize, limit: usize, observe: bool, valid: Option<Timestamp>, overlay: Option<rtdb_search::HeldTextCorpus>,
    ) -> Result<(rtdb_search::OwnedSearchBatch, Vec<OwnedRangeWitness>)> {
        self.held.admit_read().await?;
        let rank = rtdb_search::OwnedRankQuery { owner: &self.held.owner, partitions, text: query, offset, limit, valid_at: valid };
        let work = rtdb_search::owned_ranked_overlay_batch(
            self.held.guard_context(Arc::clone(&self.held.context), partitions.iter().map(|(relation, _)| relation))?, rank, overlay,
        );
        let hits = self.held.context.reading(work).await?;
        let mut witnesses = Vec::with_capacity(partitions.len());
        if observe {
            for (relation, _) in partitions {
                if let Some(witness) = self.held.relation_witness(relation)? {
                    witnesses.push(witness);
                }
            }
        }
        self.held.check_relations(partitions.iter().map(|(relation, _)| relation))?;
        Ok((hits, witnesses))
    }

    /// Ranks the selected clear vectors by exact cosine distance at this read's cut.
    #[cfg(feature = "search")]
    pub async fn nearest_batch(
        &self, partitions: &[rtdb_search::NearestPartition], query: &rtdb_search::NearestQuery,
        observe: bool, valid: Option<Timestamp>, overlay: Option<rtdb_search::HeldVectorOverlay>,
    ) -> Result<((rtdb_search::OwnedSearchBatch, bool), Vec<OwnedRangeWitness>)> {
        self.held.admit_read().await?;
        let relations = || partitions.iter().map(|partition| &partition.relation);
        let work = rtdb_search::owned_nearest_batch(self.held.guard_context(Arc::clone(&self.held.context), relations())?, &self.held.owner, partitions, query, valid, overlay);
        let hits = self.held.context.reading(work).await?;
        let mut witnesses = Vec::with_capacity(partitions.len());
        if observe {
            for relation in relations() {
                if let Some(witness) = self.held.relation_witness(relation)? {
                    witnesses.push(witness);
                }
            }
        }
        self.held.check_relations(relations())?;
        Ok((hits, witnesses))
    }

    pub async fn range_world_overlay(
        &self, world: rtdb_types::Iid, relation: &rtdb_types::OwnedRelation,
        path: &rtdb_types::OwnedRelation, request: rtdb_ordered_index::OwnedRangeRequest<'_>, valid: Timestamp,
    ) -> Result<rtdb_ordered_index::OwnedRangePage> {
        self.range_page(&relation.in_world(world)?, path, rtdb_ordered_index::RowBounds::Compound(request), Some(valid)).await
    }

    pub async fn spatial_path_ready(&self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation) -> Result<bool> {
        self.held.admit_read().await?;
        let context = self.held.relation_context(relation)?;
        let work = Box::pin(rtdb_spatial::path_ready(Arc::clone(&context), &self.held.owner, relation, path));
        let ready = context.reading(work).await?;
        self.held.check_relation(relation)?;
        Ok(ready)
    }

    /// Evaluates a spatial path at this held cut.
    pub async fn spatial(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_spatial::Request<'_>, observe: bool,
    ) -> Result<(rtdb_spatial::Page, Option<OwnedRangeWitness>)> {
        self.spatial_projected(relation, path, request, observe, rtdb_spatial::Projection::Identities).await
    }

    /// Evaluates a spatial path and returns the requested Arrow projection at this held cut.
    pub async fn spatial_projected(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_spatial::Request<'_>, observe: bool, projection: rtdb_spatial::Projection<'_>,
    ) -> Result<(rtdb_spatial::Page, Option<OwnedRangeWitness>)> {
        self.spatial_page(relation, path, request, observe, projection, None).await
    }

    pub async fn spatial_page(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_spatial::Request<'_>, observe: bool, projection: rtdb_spatial::Projection<'_>,
        prepared: Option<&rtdb_spatial::PreparedRegion>,
    ) -> Result<(rtdb_spatial::Page, Option<OwnedRangeWitness>)> {
        self.held.admit_read().await?;
        let context = self.held.relation_context(relation)?;
        let work = Box::pin(async {
            if let Some(prepared) = prepared {
                rtdb_spatial::read_prepared(Arc::clone(&context), &self.held.owner, relation, path, prepared, request, projection).await
            } else {
                rtdb_spatial::read_held(Arc::clone(&context), &self.held.owner, relation, path, request, projection).await
            }
        });
        let page = context.reading(work).await?;
        let witness = if observe { self.held.relation_witness(relation)? } else { None };
        self.held.check_relation(relation)?;
        Ok((page, witness))
    }

    pub async fn open_spatial_range(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_spatial::Request<'_>, observe: bool, projection: rtdb_spatial::Projection<'_>,
        region: &rtdb_spatial::PreparedRegion,
    ) -> Result<(HeldSpatialRange, rtdb_spatial::Page, Option<OwnedRangeWitness>)> {
        self.held.admit_read().await?;
        let context = self.held.relation_context(relation)?;
        let lease = context.catalog.read_lease();
        let work = async {
            let matches = rtdb_spatial::PreparedRange::prepare(
                Arc::clone(&context), &self.held.owner, relation, path, region, &request,
            ).await?;
            let after = match request.page {
                rtdb_spatial::PageOrder::Identity { after } => after,
                rtdb_spatial::PageOrder::NearestOnce => unreachable!("validated range order"),
            };
            let page = matches.page(Arc::clone(&context), &self.held.owner, after, request.limit, projection).await?;
            Ok::<_, Anomaly>((matches, page))
        };
        let (matches, page) = rtdb_storage::IoRegion::retaining(context.clone(), rtdb_storage::IoRegion::leased(lease, work)).await?;
        let witness = if observe { self.held.relation_witness(relation)? } else { None };
        self.held.check_relation(relation)?;
        Ok((HeldSpatialRange { held_context: Arc::downgrade(&self.held.context), matches }, page, witness))
    }

    pub async fn next_spatial_range(
        &self, held: &HeldSpatialRange, after: rtdb_columnar::EntityIdRef<'_>,
        limit: usize, observe: bool, projection: rtdb_spatial::Projection<'_>,
    ) -> Result<(rtdb_spatial::Page, Option<OwnedRangeWitness>)> {
        if !held.held_context.upgrade().is_some_and(|original| Arc::ptr_eq(&original, &self.held.context)) {
            return Err(Anomaly::incorrect("rtdb.owned/spatial-hold", "Spatial range belongs to another read"));
        }
        self.held.admit_read().await?;
        let relation = held.matches.relation();
        let context = self.held.relation_context(relation)?;
        let lease = context.catalog.read_lease();
        let work = held.matches.page(Arc::clone(&context), &self.held.owner, Some(after), limit, projection);
        let page = rtdb_storage::IoRegion::retaining(context, rtdb_storage::IoRegion::leased(lease, work)).await?;
        let witness = if observe { self.held.relation_witness(relation)? } else { None };
        self.held.check_relation(relation)?;
        Ok((page, witness))
    }

    pub async fn open_spatial_probe(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_spatial::Request<'_>, observe: bool, columns: &[&str],
        region: &rtdb_spatial::PreparedRegion, probe: rtdb_spatial::Probe<'_>,
    ) -> Result<(rtdb_spatial::Page, Option<OwnedRangeWitness>, Option<HeldSpatialProbe>)> {
        self.held.admit_read().await?;
        let context = self.held.relation_context(relation)?;
        let path = rtdb_spatial::PreparedPath { relation, path, region };
        let work = Box::pin(rtdb_spatial::open_probe(Arc::clone(&context), &self.held.owner, path, request, columns, probe));
        let (page, matches) = context.reading(work).await?;
        let witness = if observe { self.held.relation_witness(relation)? } else { None };
        self.held.check_relation(relation)?;
        let retained = matches.map(|matches| HeldSpatialProbe { held_context: Arc::downgrade(&self.held.context), matches });
        Ok((page, witness, retained))
    }

    pub async fn next_spatial_probe(
        &self, held: &HeldSpatialProbe, after: rtdb_columnar::EntityIdRef<'_>,
        limit: usize, observe: bool, columns: &[&str], probe: rtdb_spatial::Probe<'_>,
    ) -> Result<(rtdb_spatial::Page, Option<OwnedRangeWitness>)> {
        if !held.held_context.upgrade().is_some_and(|original| Arc::ptr_eq(&original, &self.held.context)) {
            return Err(Anomaly::incorrect("rtdb.owned/spatial-hold", "Spatial probe belongs to another read"));
        }
        self.held.admit_read().await?;
        let relation = held.matches.relation();
        let context = self.held.relation_context(relation)?;
        let work = Box::pin(held.matches.page(Arc::clone(&context), &self.held.owner, after, limit, columns, probe));
        let page = context.reading(work).await?;
        let witness = if observe { self.held.relation_witness(relation)? } else { None };
        self.held.check_relation(relation)?;
        Ok((page, witness))
    }

    pub async fn spatial_probe_page(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_spatial::Request<'_>, observe: bool, columns: &[&str],
        prepared: &rtdb_spatial::PreparedRegion, probe: rtdb_spatial::Probe<'_>,
    ) -> Result<(rtdb_spatial::Page, Option<OwnedRangeWitness>)> {
        self.held.admit_read().await?;
        let context = self.held.relation_context(relation)?;
        let path = rtdb_spatial::PreparedPath { relation, path, region: prepared };
        let work = Box::pin(rtdb_spatial::read_probe(Arc::clone(&context), &self.held.owner, path, request, columns, probe));
        let page = context.reading(work).await?;
        let witness = if observe { self.held.relation_witness(relation)? } else { None };
        self.held.check_relation(relation)?;
        Ok((page, witness))
    }

    pub async fn gather_spatial_document(
        &self, relation: &rtdb_types::OwnedRelation, id: rtdb_columnar::EntityIdRef<'_>,
        revision: Timestamp, columns: &[&str],
    ) -> Result<rtdb_spatial::Page> {
        self.held.admit_read().await?;
        let context = self.held.relation_context(relation)?;
        let work = Box::pin(rtdb_spatial::gather_document(Arc::clone(&context), &self.held.owner,
            relation, self.held.system_time(), id, revision, columns));
        let page = context.reading(work).await?;
        self.held.check_relation(relation)?;
        Ok(page)
    }

    pub async fn open_spatial_nearest(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_spatial::Request<'_>, after_radius: Option<f64>, observe: bool, projection: rtdb_spatial::Projection<'_>,
    ) -> Result<(HeldSpatialNearest, rtdb_spatial::Page, Option<OwnedRangeWitness>)> {
        self.held.admit_read().await?;
        let context = self.held.relation_context(relation)?;
        let limit = request.limit;
        let work = Box::pin(async {
            let ranking = rtdb_spatial::PreparedNearest::prepare(Arc::clone(&context), &self.held.owner, relation, path, request, after_radius).await?;
            let page = ranking.page(Arc::clone(&context), &self.held.owner, None, limit, projection).await?;
            Ok::<_, Anomaly>((ranking, page))
        });
        let (ranking, page) = context.reading(work).await?;
        let witness = if observe { self.held.relation_witness(relation)? } else { None };
        self.held.check_relation(relation)?;
        Ok((HeldSpatialNearest { held_context: Arc::downgrade(&self.held.context), ranking }, page, witness))
    }

    pub async fn next_spatial_nearest(
        &self, held: &HeldSpatialNearest, after: rtdb_spatial::NearestPosition<'_>,
        limit: usize, observe: bool, projection: rtdb_spatial::Projection<'_>,
    ) -> Result<(rtdb_spatial::Page, Option<OwnedRangeWitness>)> {
        if !held.held_context.upgrade().is_some_and(|original| Arc::ptr_eq(&original, &self.held.context)) {
            return Err(Anomaly::incorrect("rtdb.owned/spatial-hold", "Spatial ranking belongs to another read"));
        }
        self.held.admit_read().await?;
        let relation = held.ranking.relation();
        let context = self.held.relation_context(relation)?;
        let work = Box::pin(held.ranking.page(Arc::clone(&context), &self.held.owner, Some(after), limit, projection));
        let page = context.reading(work).await?;
        let witness = if observe { self.held.relation_witness(relation)? } else { None };
        self.held.check_relation(relation)?;
        Ok((page, witness))
    }

    /// Reads one covered page from the named ordered path at this held cut.
    pub async fn range(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        lower: Option<&Value>, upper: Option<&Value>, limit: usize,
    ) -> Result<rtdb_ordered_index::OwnedRangePage> {
        self.range_page(relation, path, rtdb_ordered_index::RowBounds::Leading { lower, upper, limit }, None).await
    }

    /// Reads in either direction with exclusive full-key continuation at this held cut.
    pub async fn range_page_by_key(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_ordered_index::OwnedRangeRequest<'_>,
    ) -> Result<rtdb_ordered_index::OwnedRangePage> {
        self.range_page(relation, path, rtdb_ordered_index::RowBounds::Compound(request), None).await
    }

    pub async fn range_page_by_key_at_observed(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_ordered_index::OwnedRangeRequest<'_>, valid_at: Option<Timestamp>,
    ) -> Result<(rtdb_ordered_index::OwnedRangePage, Option<OwnedRangeWitness>)> {
        let (lower, upper, after) = (request.lower, request.upper, request.after);
        let page = self.range_page(relation, path, rtdb_ordered_index::RowBounds::Compound(request), valid_at).await?;
        let mut evidence = self.held.relation_witness(relation)?;
        if let (Some(evidence), Some(valid_at)) = (evidence.as_mut(), valid_at.filter(|_| after.is_none())) {
            evidence.region = self.fixed_range_evidence(relation, path, evidence.frontier, valid_at, lower, upper)
                .await.unwrap_or(None).map(rtdb_fold::OwnedRangeEvidence::FixedPath).map(Arc::new);
        }
        self.held.check_relation(relation)?;
        Ok((page, evidence))
    }

    pub async fn range_page_by_key_covered(
        &self,
        relation: &rtdb_types::OwnedRelation,
        path: &rtdb_types::OwnedRelation,
        request: rtdb_ordered_index::OwnedRangeRequest<'_>,
    ) -> Result<(rtdb_ordered_index::OwnedRangePage, Option<OwnedRangeWitness>, Option<Timestamp>)> {
        self.held.admit_read().await?;
        if self.held.rows().lifetime_point_duration(relation).await?.is_some() {
            return Err(rtdb_ordered_index::uncovered_owned_range());
        }
        let (page, until) = rtdb_ordered_index::owned_range_in(
            self.held.relation_context(relation)?, &self.held.owner, relation, path,
            rtdb_ordered_index::RowBounds::Compound(request), None, Some(self.held.witness_until),
        ).await?;
        let until = until.ok_or_else(rtdb_ordered_index::uncovered_owned_range)?;
        let mut witness = self.held.relation_witness(relation)?
            .ok_or_else(rtdb_ordered_index::uncovered_owned_range)?;
        witness.until = until;
        self.check_covered_range_release(relation, until)?;
        Ok((page, Some(witness), Some(until)))
    }

    pub fn check_covered_range_release(
        &self, relation: &rtdb_types::OwnedRelation, until: Timestamp,
    ) -> Result<()> {
        self.held.check_relation(relation)?;
        if until <= self.held.now() {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/range-clock-expired",
                "The covered range reached its valid-time cutoff"));
        }
        Ok(())
    }

    /// A live lifetime page certifies its release horizon at held present.
    pub async fn range_page_by_key_lifetime(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_ordered_index::OwnedRangeRequest<'_>, valid_at: Option<Timestamp>,
    ) -> Result<(rtdb_ordered_index::OwnedRangePage, Option<OwnedRangeWitness>, Option<Timestamp>)> {
        let Some(duration) = self.held.rows().lifetime_point_duration(relation).await? else {
            return self.range_page_by_key_at_observed(relation, path, request, valid_at)
                .await.map(|(page, witness)| (page, witness, None));
        };
        self.held.admit_read().await?;
        let present = self.held.present.system_time;
        if valid_at.is_some_and(|at| at != present) {
            return Err(lifetime_read_unavailable());
        }
        let valid = rtdb_types::Interval::at(present)?;
        let guard = self.held.relation_release_guard_for([relation], true)?;
        let context = Arc::clone(&self.held.context).with_owned_read_guard(guard);
        context.check_cancelled()?;
        let page = rtdb_ordered_index::owned_range(Arc::clone(&context), &self.held.owner, relation, path,
            rtdb_ordered_index::RowBounds::Compound(request), Some(present)).await?;
        let expiry = if let Some(batch) = &page.batch {
            let batch = batch.batch();
            match rtdb_query::try_owned_lifetime_range_expiry(&context, &self.held.owner, relation, batch, valid, duration).await {
                Ok(Some(expiry)) => Some(expiry),
                // A batch can encounter failures in IID order. Reopen the
                // points in page order to preserve the first refusal.
                _ => self.lifetime_range_expiry_by_point(&context, relation, batch, valid, duration).await?,
            }
        } else { None };
        self.check_lifetime_range_release(relation, expiry)?;
        let evidence = self.held.relation_witness_for(relation, true, expiry)?;
        Ok((page, evidence, expiry))
    }

    async fn lifetime_range_expiry_by_point(
        &self, context: &Arc<QueryContext>, relation: &rtdb_types::OwnedRelation,
        batch: &arrow_array::RecordBatch, valid: Interval, duration: i64,
    ) -> Result<Option<Timestamp>> {
        let present = valid.lower();
        let (column, field) = batch.schema_ref().column_with_name("_id").ok_or_else(lifetime_read_unavailable)?;
        let ids = batch.column(column).as_ref();
        let mut expiry: Option<Timestamp> = None;
        for row in 0..batch.num_rows() {
            context.check_cancelled()?;
            let size = rtdb_columnar::estimate_read_value_bytes(field, ids, row)?;
            let _identity = context.memory.reserve(size.saturating_add(4096))?;
            let id = owned_range_id(ColumnReader::new(field)?.read_owned_entity_id(ids, row)?)?;
            let mut point = rtdb_query::open_owned_point(
                Arc::clone(context), &self.held.owner, relation, &id, Some(valid), Some(&["_id", "_system_from", "_valid_from", "_valid_to"]),
            ).await?.ok_or_else(lifetime_read_unavailable)?;
            let mut until = None;
            while let Some(part) = point.next_batch().await? {
                for index in 0..part.batch().num_rows() {
                    if until.is_some() { return Err(lifetime_read_unavailable()); }
                    let revision = rtdb_query::owned_row_revision(part.batch(), index, &id, &context.memory)?;
                    let (_, cutoff) = rtdb_query::owned_row_lifetime(part.batch(), index, revision, duration)?;
                    if revision > present || cutoff <= present { return Err(lifetime_read_unavailable()); }
                    until = Some(cutoff);
                }
            }
            let until = until.ok_or_else(lifetime_read_unavailable)?;
            expiry = Some(expiry.map_or(until, |prior| prior.min(until)));
        }
        Ok(expiry)
    }

    pub fn check_lifetime_range_release(
        &self, relation: &rtdb_types::OwnedRelation, until: Option<Timestamp>,
    ) -> Result<()> {
        self.held.check_live_point_relation(relation)?;
        if until.is_some_and(|until| until <= self.held.now()) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/lifetime-expired",
                "The held range reached its creation lifetime"));
        }
        Ok(())
    }

    async fn fixed_range_evidence(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        frontier: i64, valid_at: Timestamp,
        lower: Option<rtdb_ordered_index::OwnedKeyBound<'_>>, upper: Option<rtdb_ordered_index::OwnedKeyBound<'_>>,
    ) -> Result<Option<rtdb_fold::FixedRangeEvidence>> {
        use rtdb_fold::FixedRangeEvidence;
        let rule = rtdb_query::read_owned_fixed_range_rule(Arc::clone(&self.held.context), &self.held.owner, relation).await?;
        let Some(rule) = rule.filter(|rule| rule.valid_at == valid_at && rule.path == path.name()) else { return Ok(None); };
        let revision = self.held.covered_range_anchor(relation, frontier).await?;
        let lower = lower.map(|bound| bound.fixed_key(&rule.column)).transpose()?;
        let upper = upper.map(|bound| bound.fixed_key(&rule.column)).transpose()?;
        Ok(Some(FixedRangeEvidence { rule, revision, lower, upper }))
    }

    /// Counts a covered full-key range at this held system cut and an explicit valid instant.
    pub async fn count_range(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_ordered_index::OwnedCountRequest<'_>,
    ) -> Result<rtdb_ordered_index::OwnedRangeCount> {
        self.held.admit_read().await?;
        let lifetime = self.held.rows().lifetime_point_duration(relation).await?;
        let context = if lifetime.is_some() {
            if request.valid_at != self.held.present.system_time {
                return Err(lifetime_read_unavailable());
            }
            Arc::clone(&self.held.context).with_owned_read_guard(self.held.relation_release_guard_for([relation], true)?)
        } else {
            self.held.relation_context(relation)?
        };
        let result = rtdb_ordered_index::owned_count_at(context, &self.held.owner, relation, path, request, lifetime).await?;
        self.check_lifetime_range_release(relation, result.expiry)?;
        Ok(result)
    }

    pub async fn count_range_observed(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_ordered_index::OwnedCountRequest<'_>,
    ) -> Result<(rtdb_ordered_index::OwnedRangeCount, Option<OwnedRangeWitness>)> {
        let counted = self.count_range(relation, path, request).await?;
        let evidence = self.held.relation_witness_for(relation, true, counted.expiry)?;
        Ok((counted, evidence))
    }

    /// Read an exact covered sum of the path's last signed Int64 field before the identity.
    pub async fn measure_range_observed(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        request: rtdb_ordered_index::OwnedCountRequest<'_>,
    ) -> Result<(rtdb_ordered_index::OwnedRangeCount, Option<OwnedRangeWitness>)> {
        self.held.admit_read().await?;
        let lifetime = self.held.rows().lifetime_point_duration(relation).await?;
        if lifetime.is_some() {
            return Err(rtdb_ordered_index::uncovered_owned_range());
        }
        let context = self.held.relation_context(relation)?;
        let counted = rtdb_ordered_index::owned_total_at(
            context, &self.held.owner, relation, path, request, None, true,
        ).await?;
        let evidence = self.held.relation_witness_for(relation, true, None)?;
        Ok((counted, evidence))
    }

    /// Reads a covered ordered page at an admitted historical Root cut.
    pub async fn range_page_by_key_at_system(
        &self,
        relation: &rtdb_types::OwnedRelation,
        path: &rtdb_types::OwnedRelation,
        request: rtdb_ordered_index::OwnedRangeRequest<'_>,
        system: Timestamp,
        valid: Timestamp,
    ) -> Result<rtdb_ordered_index::OwnedRangePage> {
        valid.next()?;
        let context = self.ordered_root_context(relation, system).await?;
        let page = rtdb_ordered_index::owned_range(
            Arc::clone(&context), &self.held.owner, relation, path,
            rtdb_ordered_index::RowBounds::Compound(request), Some(valid),
        ).await?;
        let Some((column, field)) = page.schema.column_with_name("_id") else {
            return Err(historical_owned_read::unavailable());
        };
        if let Some(batch) = &page.batch {
            let array = batch.batch().column(column).as_ref();
            for row in 0..array.len() {
                let bytes = rtdb_columnar::estimate_read_value_bytes(field, array, row)?;
                let _charge = context.memory.reserve(bytes.saturating_add(4096))?;
                let id = owned_range_id(rtdb_columnar::read_execution_owned_entity_id(field, array, row)?)?;
                self.held.check_point_purge_floor(relation, &id, system).await?;
            }
        }
        self.held.check_relation(relation)?;
        Ok(page)
    }

    /// Counts a covered historical Root range using the erase-filtered index roots.
    pub async fn count_range_at_system(
        &self,
        relation: &rtdb_types::OwnedRelation,
        path: &rtdb_types::OwnedRelation,
        request: rtdb_ordered_index::OwnedCountRequest<'_>,
        system: Timestamp,
    ) -> Result<rtdb_ordered_index::OwnedRangeCount> {
        let context = self.ordered_root_context(relation, system).await?;
        let result = rtdb_ordered_index::owned_count(context, &self.held.owner, relation, path, request).await?;
        self.held.check_relation(relation)?;
        Ok(result)
    }

    /// Measures a covered historical Root range under the same retained cut as count.
    pub async fn measure_range_at_system(
        &self,
        relation: &rtdb_types::OwnedRelation,
        path: &rtdb_types::OwnedRelation,
        request: rtdb_ordered_index::OwnedCountRequest<'_>,
        system: Timestamp,
    ) -> Result<rtdb_ordered_index::OwnedRangeCount> {
        let context = self.ordered_root_context(relation, system).await?;
        let result = rtdb_ordered_index::measure_owned_cut(context, &self.held.owner, relation, path, request).await?;
        self.held.check_relation(relation)?;
        Ok(result)
    }

    async fn ordered_root_context(
        &self, relation: &rtdb_types::OwnedRelation, system: Timestamp,
    ) -> Result<Arc<QueryContext>> {
        rtdb_types::OwnedRelation::new(relation.name())?;
        self.held.admit_root_system(relation, system).await?;
        let context = self.held.relation_context(relation)?;
        if context.owned_held_cut() == Some(system) {
            Ok(context)
        } else {
            context.with_owned_system_cut(system, &context.cancellation)
        }
    }

    async fn range_page(
        &self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
        bounds: rtdb_ordered_index::RowBounds<'_>, valid_at: Option<Timestamp>,
    ) -> Result<rtdb_ordered_index::OwnedRangePage> {
        self.held.admit_read().await?;
        let result = rtdb_ordered_index::owned_range(self.held.relation_context(relation)?, &self.held.owner, relation, path, bounds, valid_at).await?;
        self.held.check_relation(relation)?;
        Ok(result)
    }
}

fn owned_range_id(id: Option<EntityIdRef<'_>>) -> Result<EntityId> {
    id.map_or_else(|| Value::Null.entity_id(), |id| Ok(id.into_owned()))
}
