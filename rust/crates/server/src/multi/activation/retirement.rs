use rtdb_stream_journal::StreamJournal;

use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Retirement {
    pub(super) epoch: NonZeroU64,
    pub(super) cut: Option<SignedApplicationCut>,
}

impl Retirement {
    pub(super) fn valid(self, state: &State) -> bool {
        state.grants_closed && state.destination_cell().is_some()
            && state.custody == Custody::Unused && state.ranked.is_none()
            && self.cut.is_none_or(|cut| {
                cut.valid() && state.floor.as_ref().is_some_and(|floor| {
                    let floor = floor.source;
                    cut.journal == floor.journal && cut.stream == floor.stream
                        && cut.through >= floor.through
                        && (cut.through != floor.through || cut.root == floor.root)
                })
            })
    }
}

impl ActivationAuthority {
    /// Permanently closes serving grants for the exact binding. Retries recover the
    /// original residence epoch even if its directory assignment has since advanced.
    pub async fn schedule_retirement(
        &self, name: &str, expected: Binding, residence_epoch: NonZeroU64,
    ) -> Result<NonZeroU64> {
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            self.require_cell_binding(state, expected)?;
            if state.custody != Custody::Unused || state.ranked.is_some() {
                return Err(conflict());
            }
            if state.retirement.is_some() {
                return Ok(None);
            }
            let mut next = state.clone();
            next.grants_closed = true;
            next.retirement = Some(Retirement { epoch: residence_epoch, cut: None });
            Ok(Some(next))
        }).await?;
        state.retirement.map(|retirement| retirement.epoch).ok_or_else(corrupt)
    }

    pub async fn scheduled_retirement(&self, name: &str, expected: Binding) -> Result<Option<NonZeroU64>> {
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        self.require_cell_binding(&state, expected)?;
        Ok(state.retirement.map(|retirement| retirement.epoch))
    }

    /// Seals the scheduled incarnation under its commissioned application prefix
    /// and records the authenticated end on the activation control stream.
    pub async fn seal_application_retirement(
        &self, name: &str, expected: Binding, epoch: NonZeroU64, application: &JournalFile,
    ) -> Result<SignedApplicationCut> {
        self.access.require_operator()?;
        let (journal, root) = crate::multi::root_stream::connect_reader_binding(application).await?;
        self.seal_bound_retirement(name, expected, epoch, &journal, &root).await
    }

    async fn seal_bound_retirement(
        &self, name: &str, expected: Binding, epoch: NonZeroU64, journal: &StreamJournal, root: &RootStream,
    ) -> Result<SignedApplicationCut> {
        self.access.require_operator()?;
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        let (retirement, floor) = self.retirement_source(&state, expected, epoch)?;
        let stream = root.lookup(&BindingKey::Incarnation { incarnation: expected.incarnation })
            .await?.ok_or_else(conflict)?;
        if floor.journal != journal.anchor().journal().0 || floor.stream != stream
            || !self.control_anchor().ok_or_else(unavailable)?.independent_of(journal.anchor())
        {
            return Err(conflict());
        }
        if let Some(cut) = retirement.cut {
            return Ok(cut);
        }

        let cut = self.seal_application_prefix(journal, stream, Some(floor)).await?;
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            let (current, current_floor) = self.retirement_source(state, expected, epoch)?;
            if current_floor != floor || current.cut.is_some_and(|prior| prior != cut) {
                return Err(conflict());
            }
            if current.cut.is_some() {
                return Ok(None);
            }
            let mut next = state.clone();
            next.retirement = Some(Retirement { epoch, cut: Some(cut) });
            Ok(Some(next))
        }).await?;
        state.retirement.and_then(|retirement| retirement.cut).ok_or_else(corrupt)
    }

    fn retirement_source(
        &self, state: &State, expected: Binding, epoch: NonZeroU64,
    ) -> Result<(Retirement, SignedApplicationCut)> {
        self.require_cell_binding(state, expected)?;
        let retirement = state.retirement.filter(|retirement| retirement.epoch == epoch).ok_or_else(conflict)?;
        let floor = state.floor.as_ref().ok_or_else(conflict)?;
        Ok((retirement, floor.source))
    }

}

#[cfg(test)]
mod tests {
    use rtdb_lineage::ApplicationStream;
    use rtdb_stream_journal::{Journal as _, testing::{Cluster, Options, genesis}};

    use super::*;

    #[tokio::test]
    async fn retirement_seals_the_commissioned_prefix_once() {
        const NAME: &str = "example";
        const PRINCIPAL: &str = "urn:logkeeper:client:disposal-application";
        let control = testing::Control::start().await;
        let identity = Uuid::new_v4();
        let cell = Uuid::new_v4();
        let mut operator = testing::fast(control.authority(identity).await);
        Arc::get_mut(&mut operator).unwrap().serving_cell = Some(cell);
        let binding = operator.bootstrap_bound_cell(NAME, Uuid::new_v4()).await.unwrap();
        let epoch = NonZeroU64::new(7).unwrap();

        let cluster = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
        let journal = Arc::new(StreamJournal::for_cluster(&cluster, PRINCIPAL).unwrap());
        let configured = genesis(&cluster, 71);
        let root = RootStream::connect(journal.clone(), configured.stream_id(), configured).await.unwrap();
        let key = BindingKey::Incarnation { incarnation: binding.incarnation };
        let stream = root.bind(key.clone()).await.unwrap();
        let first = Lsn(1);
        journal.seal(stream, Epoch(1)).await.unwrap();
        journal.append(stream, Epoch(1), first, vec![Bytes::from_static(b"commissioned")]).await.unwrap();
        operator.commission_bound_application(NAME, binding, &journal, &root).await.unwrap();
        operator.commission_bound_application(NAME, binding, &journal, &root).await.unwrap();
        let (_, state) = operator.read(NAME).await.unwrap();
        let floor = state.unwrap().floor.unwrap().source;
        let application = ApplicationStream { stream, anchor: journal.anchor() };
        assert_eq!(floor, SignedApplicationCut::verify(&journal.cut(stream, first).await.unwrap(), application).unwrap());
        assert!(operator.seal_bound_retirement(NAME, binding, epoch, &journal, &root).await.is_err());

        let unregistered = operator.bootstrap_bound_cell("unregistered", Uuid::new_v4()).await.unwrap();
        operator.schedule_retirement("unregistered", unregistered, epoch).await.unwrap();
        assert!(operator.seal_bound_retirement("unregistered", unregistered, epoch, &journal, &root).await.is_err());

        operator.schedule_retirement(NAME, binding, epoch).await.unwrap();
        assert!(operator.seal_bound_retirement(NAME, binding, NonZeroU64::new(8).unwrap(), &journal, &root).await.is_err());
        let alternate = genesis(&cluster, 72);
        let other_root = RootStream::connect(journal.clone(), alternate.stream_id(), alternate).await.unwrap();
        let other_stream = other_root.bind(key).await.unwrap();
        assert_ne!(stream, other_stream);
        assert!(operator.seal_bound_retirement(NAME, binding, epoch, &journal, &other_root).await.is_err());
        let through = Lsn(2);
        journal.append(stream, Epoch(1), through, vec![Bytes::from_static(b"admitted before close")]).await.unwrap();

        let sealed = operator.seal_bound_retirement(NAME, binding, epoch, &journal, &root).await.unwrap();
        assert_eq!(sealed.through, through);
        let certificate = journal.cut(stream, through).await.unwrap();
        assert_eq!(sealed, SignedApplicationCut::verify(&certificate, application).unwrap());
        assert!(matches!(
            journal.append(stream, Epoch(1), Lsn(3), vec![Bytes::from_static(b"late")]).await,
            Err(JournalError::Fenced { .. })
        ));

        let mut reopened = control.authority_as(testing::PEER, identity).await;
        Arc::get_mut(&mut reopened).unwrap().serving_cell = Some(cell);
        assert_eq!(reopened.seal_bound_retirement(NAME, binding, epoch, &journal, &root).await.unwrap(), sealed);
        let (_, state) = reopened.read(NAME).await.unwrap();
        let state = state.unwrap();
        assert_eq!(state.retirement, Some(Retirement { epoch, cut: Some(sealed) }));
        assert_eq!(state.floor.unwrap().source, floor);
        assert_eq!(journal.cut(stream, through).await.unwrap().verified_epoch(journal.anchor()).unwrap(),
                   certificate.verified_epoch(journal.anchor()).unwrap());
    }
}
