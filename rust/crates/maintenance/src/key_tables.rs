use rtdb_fold_persisted::catalog::{PublishRecord, proto::publication};
use rtdb_format::catalog::entry::TableEntry;
use rtdb_columnar::object_keys::TrieKey;
use rtdb_columnar::page_layout::ObjectForm;
use {rtdb_value::{error::Result, id::StatsSeed}, rtdb_budget::kernel::{ObjectRef, Publication}};
use tokio_util::sync::CancellationToken;
use std::collections::BTreeSet;
use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_fold_core::index::section::Section;
use rtdb_fold_persisted::index::{SectionKey, open_section, section_object};
use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_name::UnitName;

use crate::{CompactionJob, allocation::FreshNames, merge::{MergeOutput, SegmentCompactor, layout::Normalized}};

impl SegmentCompactor {
    pub(crate) async fn publish_outputs(
        &self,
        job: &CompactionJob,
        entry: &TableEntry,
        outputs: Vec<MergeOutput>,
        seed: StatsSeed,
        cancellation: &CancellationToken,
    ) -> Result<PublishRecord> {
        let mut outputs = outputs.into_iter().map(|output| output.finish(&self.memory, cancellation)).collect::<Result<Vec<_>>>()?;
        // A file the horizon emptied is dropped rather than published, or a horizon rewrite would offer it again.
        if job.horizon.is_some() {
            outputs.retain(|output| !output.leaves.is_empty());
        }
        let mut outputs = outputs.into_iter();
        let initial = outputs.next();
        let mut files = Vec::new();
        let mut names = FreshNames::new();
        for output in outputs.chain(initial) {
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let key = TrieKey::new(
                job.output.level(),
                output.recency,
                job.output.part().to_vec(),
                job.output.through(),
            )?
            .with_epoch(job.output.epoch());
            let Normalized { data: data_file, metadata: meta_file, summary, run_index } = output.normalize(
                &self.config,
                &self.memory,
                seed,
                cancellation,
            )?;
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let data = self.put_fresh(&mut names, ObjectForm::ArrowIpc, data_file).await?;
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let meta = self.put_fresh(&mut names, ObjectForm::Opaque, meta_file).await?;
            files.push(publication::File {
                data: Some(data),
                metadata: Some(meta),
                trie_key: Some(key.to_string()),
                summary: Some(summary),
                run_index: Some(run_index.into()),
                ..Default::default()
            });
        }
        self.carry_sections(job, &mut files, &mut names).await?;
        let publication = Publication {
            table_oid: entry.oid,
            base: rtdb_value::coord::Lsn(job.base.0),
            inputs: job.names().collect(),
            tail: None,
            outputs: files.iter().cloned().map(ObjectRef::try_from).collect::<Result<_>>()?,
            drop_markers_below: None,
            absorbs_erase: job.absorbs_erase,
            horizon: job.horizon,
        };
        PublishRecord::new(&publication, files)
    }

    /// Carries the inputs' index sections into the outputs (wave 46 I1, `dev/architecture/index.md`): each index's
    /// sections are merged into one, netting the assertion and retraction of every version settled at or before the
    /// job's horizon ([`Section::merge`]), carried by the last output, and every other output carries an empty section of
    /// it, so each output provably holds its entries and the live files' sections still sum to the index at every
    /// retained cut. An input that should hold a section and has none refuses `rtdb.index/section-missing`.
    async fn carry_sections(&self, job: &CompactionJob, files: &mut [publication::File], names: &mut FreshNames) -> Result<()> {
        let Some((last, others)) = files.split_last_mut() else { return Ok(()) };
        let keys: BTreeSet<SectionKey> = job.inputs.iter()
            .flat_map(|input| input.trie().index_sections().sections.iter().map(|((identity, generation), _)| SectionKey {
                table: job.table.clone(), identity: *identity, generation: *generation,
            }))
            .collect();
        let horizon = job.horizon.map_or(i64::MIN, |horizon| horizon.0);
        for key in keys {
            let mut sections = Vec::with_capacity(job.inputs.len());
            for input in &job.inputs {
                let Some(object) = section_object(input.trie(), &key)? else { continue };
                let bytes = self.store.read_object(&object.key, ObjectRead::Whole).await?;
                sections.push(open_section(&bytes, object, &key.table, input.cap())?);
            }
            let merged = Section::merge(sections, horizon)?;
            last.sections.push(self.put_section(names, &key, &merged).await?);
            for other in others.iter_mut() {
                other.sections.push(self.put_section(names, &key, &Section::default()).await?);
            }
        }
        Ok(())
    }

    async fn put_section(&self, names: &mut FreshNames, key: &SectionKey, section: &Section) -> Result<publication::IndexSection> {
        let name = names.next();
        let unit = ObjectKey::new(name.to_string()).and_then(UnitName::new).map_err(crate::invalid)?;
        let stored = self.store.put_unit(&unit, ObjectForm::Opaque, Bytes::from(section.encode())).await?;
        Ok(publication::IndexSection {
            identity: Some(key.identity.to_vec()),
            generation: Some(key.generation),
            object: Some(publication::PhysicalObject {
                sealed: rtdb_fold_persisted::catalog::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
                name: Some(name.history_name().into()),
                sha256: Some(stored.sha256.to_vec()),
                length: Some(stored.length),
                version: None,
            }),
        })
    }
}
