"""Mutation controls for the storage shells (spec/storage.allium): unit store, keys and object stores."""

from shell_tests.base import ShellCase


class StorageShellTests(ShellCase):
    def test_keyring_codec_preserves_all_runs_and_their_checked_fields(self):
        encode = "the stored keyring preserves the swap floor, cover, punctures, scoped patch pages and object names in order"
        decode = "only a canonical checked keyring can supply scoped pages"
        for law, original, mutant in (
            (encode, "tail: node.seed.as_bytes()", "tail: &[]"),
            (encode, "out.extend(keyring.closed_through.to_be_bytes());", ""),
            (encode, "PUNCTURES, punctures.len()", "PUNCTURES, 0"),
            (encode, "scope: successor.scope", "scope: [0; 16]"),
            (encode, "segment: successor.segment", "segment: 0"),
            (encode, "(object.to_be_bytes(), name.as_bytes())", "(object.to_le_bytes(), name.as_bytes())"),
            (decode, "stored::read(input.left())", "stored::read(bytes)"),
            (decode, "leaf.index()?;", ""),
            (decode, "insert(Successor { patch, page, scope, segment })", "insert(Successor { patch, page, scope, segment: 0 })"),
            (decode, "Leaf { object, page: 0 }.index()?;", ""),
            (decode, "exclude_punctures(&cover, &punctures)?;", ""),
        ):
            self.check_rejected_replacements("page-successors", law, original, (mutant,))

    def test_key_scope_arguments_and_claim_refusal(self):
        ring = "a dedicated keyring uses the domain, full lineage and compartment in order"
        cold = "a cold object binds its immutable name after its unit"
        custody = "custody context keeps the lineage, originating database and group distinct"
        page = "page derivation passes the object before the page under the page domain"
        seal = "an individual seal binds the full supplied salt under the seal domain"
        claim = "a refused claim reports the typed invalid claim anomaly"
        for law, original, mutant in (
            (ring, "&lineage.0, &compartment_unit.0", "&[0; 16], &compartment_unit.0"),
            (ring, "&lineage.0, &compartment_unit.0", "&lineage.0, &[0; 32]"),
            (ring, "keyring: step::keyring(&digest)", "keyring: [0; 16]"),
            (cold, 'step::object_prefix(b"rtdb/cold-object/v1\\0", &unit.0)', 'b"rtdb/cold-object/v1\\0"'),
            (cold, "hash.update(key.as_bytes());", ""),
            (custody, "&lineage, &origin, &group", "&lineage, &group, &origin"),
            (page, "leaf_bytes(leaf.object, leaf.page)", "leaf_bytes(leaf.page, leaf.object)"),
            (page, "page_info(&object, &page)", "page_info(&page, &object)"),
            (seal, 'b"rtdb/keyhome/page-seal/v1"', 'b"rtdb/keyhome/page/v1"'),
            (seal, "&[&salt[..]]", "&[&salt[..8]]"),
            (claim, "crate::errors::INVALID_CLAIM", "crate::errors::INVALID_ENVELOPE"),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_erased_evidence_uses_the_requested_table_and_lineage(self):
        for law, original, mutant in (
            ("the place inventory indexes all supplied places by table",
             "recorded: Some(recorded)", "recorded: None"),
            ("the row inventory indexes all supplied iids by table",
             "rows: named", "rows: BTreeMap::new()"),
            ("lineage opening derives from the requested secret",
             "Self::derive(&*secret.lineage_secret().await?)", "Self::derive(&[0; 32])"),
            ("the absence of the place inventory stays distinct from a missing table",
             "recorded.get(table).is_some_and", "recorded.get(table).is_none_or"),
            ("the table must supply a row at home or at a matching placement",
             "rows.iter().any(names)", "rows.iter().all(names)"),
        ):
            self.check_rejected_replacements("one-placer", law, original, (mutant,))

    def test_registration_consistency_precedes_family_selection(self):
        law = "reject duplicate locators and partner conflicts before family projection"
        for original, mutant in (
            ("for region in [&family.serving, &family.recovery]", "for region in [&family.serving]"),
            ("Self::merge_region(attempts, region.registered_shipments().await?)?",
             "Self::merge_region(BTreeMap::new(), region.registered_shipments().await?)?"),
            ("seen.insert(locator.clone())", "true"),
            ("attempts.get(&locator).map(|held| held == &body)", "None"),
            ('Registration::Conflict => return Err(fault("Regional shipment registrations disagree on the certificate")),',
             "Registration::Conflict => {}"),
            ("body.bucket.founder == head.family().founder", "true"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_generation_series_dispatch(self):
        for law, original, mutant in (
            ("a mint drives its own generation without a retirement handle and keeps service failures",
             "series_runs::mint(generation)", "series_runs::mint(1)"),
            ("a mint drives its own generation without a retirement handle and keeps service failures",
             "MintRefusal::Failed(error) => error,", "MintRefusal::Failed(_) => unordered(),"),
            ("the dispatched operation uses the selected slot with its original service or retirement capability",
             "dispatch(ask, retirement)", "dispatch(ask, None)"),
            ("the dispatched operation uses the selected slot with its original service or retirement capability",
             "Told::Stands(self.state(generation).await?)", "Told::Stands(self.state(1).await?)"),
            ("the dispatched operation uses the selected slot with its original service or retirement capability",
             "retirement.destroy_generation(self.name(generation))", "retirement.destroy_generation(self.name(1))"),
            ("the dispatched operation uses the selected slot with its original service or retirement capability",
             "Call::Stray => return Err(unordered()),", "Call::Stray => Told::Done,"),
            ("the destruction walk checks the grant space and service before issuing any retirement call",
             "retirement, grant.space()", "retirement, self.domain"),
            ("the destruction walk checks the grant space and service before issuing any retirement call",
             "retirement.belongs_to(self.service.as_ref())", "true"),
            ("the destruction walk checks the grant space and service before issuing any retirement call",
             "self.answer(Some(retirement), ask)", "self.answer(None, ask)"),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_replacement_name_and_settled_grant(self):
        names = "the replacement name is looked up in both parts of the source census"
        grant = "the settled grant matches the witnessed source and fence at the next generation"
        for law, original, mutant in (
            (names, "self.behind.contains_key(&database)", "false"),
            (names, "self.cut_of(database).is_some())", "false)"),
            (grant, "view.cell == self.loss.source_cell", "view.cell == self.loss.replacement_cell"),
            (grant, "grant.fence == *self", "grant.fence.generation == self.generation"),
            (grant, "follows(self.generation.get(), self.loss.expected_writer_generation.get())", "true"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_cell_shipment_and_retention(self):
        shipment = "a shipment uses the barrier and vacant slot of the same database"
        retained = "each missed database retains its own cut and original census together"
        for law, original, mutant in (
            (shipment, "self.asked(cut.bucket.database)", "self.asked(Uuid::nil())"),
            (shipment, "held.entry(cut.bucket.database)", "held.entry(Uuid::nil())"),
            (shipment, "step::shipment_slot(admitted, vacant)", "step::shipment_slot(Some(true), vacant)"),
            (retained, "point.behind.get(&database)", "point.behind.get(&Uuid::nil())"),
            (retained, "missed, point.census.0, point.cut_of(database)", "missed, self.census.0, point.cut_of(database)"),
            (retained, "point.cut_of(database)", "point.cut_of(Uuid::nil())"),
            (retained, "behind.insert(database, kept.map(|(census, _)| Timestamp(census)))", "behind.insert(database, None)"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_retained_census_time_and_cut(self):
        check = "every missed census time is checked against the cut of the same database"
        lookup = "the census lookup uses the requested database for both the missed entry and the cut"
        for law, original, mutant in (
            (check, "step::retention_matches(time.map(|at| at.0),", "step::retention_matches(None,"),
            (check, "self.cut_of(*database).is_some()", "true"),
            (check, "ordered, kept,", "ordered, true,"),
            (lookup, "self.behind.get(&database).map", "self.behind.get(&Uuid::nil()).map"),
            (lookup, "behind, self.cut_of(database).is_some(), self.census.0", "behind, true, self.census.0"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_settled_cut_floor(self):
        for law, original, mutant in (
            ("live cut bounds use the certified times and the independent version floor",
             "step::cut_retained(self.covered_version, live.restorable_floor.0)", "step::cut_retained(self.covered_position, live.restorable_floor.0)"),
            ("live cut bounds use the certified times and the independent version floor",
             "self.covered_time.0, self.bucket_time.0, now.0", "self.covered_time.0, self.bucket_time.0, i64::MAX"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_exact_cut_openings(self):
        for law, original, mutant in (
            ("a database is paired with its own verdict in manifest order",
             "self.bucket_ends.get(index)", "self.bucket_ends.first()"),
            ("a database is paired with its own verdict in manifest order",
             "verified_step::found(search)", "Some(0)"),
            ("the certified census is returned only for the corresponding living cut",
             "verified_step::restorable(end)", "!verified_step::restorable(end)"),
            ("the certified census is returned only for the corresponding living cut",
             "manifest.census_of(cut.bucket.database)", "Some(manifest.census)"),
            ("two probes of the exact bucket precede its live check",
             "live.bucket == cut.bucket", "live.bucket.database == cut.bucket.database"),
            ("two probes of the exact bucket precede its live check",
             "matches.next().is_some()", "false"),
            ("the independent witness anchors both the manifest digest and the contiguous issuer suffix",
             "view.cell == manifest.cell", "true"),
            ("the independent witness anchors both the manifest digest and the contiguous issuer suffix",
             "verified_step::manifest_position(certificate.before.position)", "Some(certificate.before.position)"),
            ("the independent witness anchors both the manifest digest and the contiguous issuer suffix",
             "verified_step::suffix_gap(link.before.position, link.position)", "false"),
            ("the independent witness anchors both the manifest digest and the contiguous issuer suffix",
             "view.head, &certificate.successors", "view.head, &[]"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_first_pool_key_order_and_confirmation(self):
        for law, original, mutant in (
            ("only a new pool key order installs its checked successor",
             "successor(replaced).ok_or_else", "successor(0).ok_or_else"),
            ("only a new pool key order installs its checked successor",
             "ordering(held.is_some())", "ordering(false)"),
            ("a confirmation keeps the exact held order and uses its own settlement bit",
             "(order, order.settled.is_some())", "(order, false)"),
            ("a confirmation keeps the exact held order and uses its own settlement bit",
             "..order.clone()", "..unrelated.clone()"),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_embedded_wal_effects(self):
        for law, original, mutant in (
            ("replay checks the preceding tip and kind before applying each entry",
             "decision.prior() == tip", "true"),
            ("replay checks the preceding tip and kind before applying each entry",
             "entry.kind() == decision.kind()", "true"),
            ("replay checks the preceding tip and kind before applying each entry",
             "decision.next() != tip", "false"),
            ("activation requires the complete replayed tip",
             "replayed.tip() != tip", "false"),
            ("activation requires the complete replayed tip",
             "Ok(bound) => bound,\n            Err(_) => None,", "Ok(bound) => bound,\n            Err(_) => Some(ImageBound::measured(db, 0)),"),
            ("a stopped journal cannot open a delivery guard",
             "if self.stopped { return Err(io::ErrorKind::NotConnected.into()); }", ""),
            ("checkpoint replacement holds an exclusive turn and installs only after publication",
             "!fold_step::exclusive(Arc::strong_count(&self.answering))", "false"),
            ("checkpoint replacement holds an exclusive turn and installs only after publication",
             "self.log.checkpoint(&image)", "self.log.checkpoint(&[])"),
            ("checkpoint replacement holds an exclusive turn and installs only after publication",
             "self.image = Self::initial_bound(&self.db, tip);", ""),
            ("checkpoint replacement holds an exclusive turn and installs only after publication",
             "self.stopped = true;\n            return Err(error);", "return Err(error);"),
            ("every encoded entry must fit the journal append limit",
             "self.log.append_limit() as u64", "MAX_IMAGE_LIMIT as u64"),
            ("every encoded entry must fit the journal append limit",
             "Ok(body)", "Ok(Vec::new())"),
            ("only nonempty removal transactions claim the larger image limit",
             "request.ops.iter().all(|op| matches!(op,", "request.ops.iter().any(|op| matches!(op,"),
            ("only nonempty removal transactions claim the larger image limit",
             "limits_step::removal_only(request.ops.len(), all_remove)", "all_remove"),
            ("only nonempty removal transactions claim the larger image limit",
             "Entry::Transaction(bytes), *next, reducing, Some(prepared)", "Entry::Transaction(bytes), *next, true, Some(prepared)"),
            ("append checks the candidate image at the decision successor before the barrier",
             "self.append_body(&entry)?", "encode(&entry).map_err(SubmitError::Storage)?"),
            ("append checks the candidate image at the decision successor before the barrier",
             "next.cut().basis.version(), &body", "self.db.cut().basis.version(), &body"),
            ("append checks the candidate image at the decision successor before the barrier",
             "next.cut().basis.version(), &body", "next.cut().basis.version(), &[]"),
            ("append checks the candidate image at the decision successor before the barrier",
             "limits_step::fits(body.len() as u64, limit)", "true"),
            ("append checks the candidate image at the decision successor before the barrier",
             "limits_step::fits(bound.bytes, limit)", "true"),
            ("append checks the candidate image at the decision successor before the barrier",
             "Self::check_image(&next, expected, limit)?", "return Err(SubmitError::TooLarge)"),
            ("append checks the candidate image at the decision successor before the barrier",
             "self.install_after_barrier(next, expected, image)", "self.install_after_barrier(next, self.log.tip(), image)"),
            ("exact admission measures the successor and checks the same limit",
             "limits_step::fits(image.bytes, limit)", "true"),
            ("exact measurement uses the captured streams and serialized snapshot size",
             "&mut streams)?;", "&mut Default::default())?;"),
            ("exact measurement uses the captured streams and serialized snapshot size",
             "..Self::measured(db, bytes)", "..Self::measured(db, 0)"),
            ("answer growth charges the body and four widening words",
             "checked_add(body)?", "checked_add(0)?"),
            ("answer growth charges the body and four widening words",
             "4 * WORD", "3 * WORD"),
            ("address growth charges every encoded record at the successor version",
             "row_addresses(at..=at)", "row_addresses(at..at)"),
            ("address growth charges every encoded record at the successor version",
             "record.encode().ok()?.len() as u64", "0"),
            ("address growth charges every encoded record at the successor version",
             "5 + 3 * 10", "5 + 2 * 10"),
            ("batch growth charges the successor commit and validated index delta",
             "let commit = next.commits", "let commit = db.commits"),
            ("batch growth charges the successor commit and validated index delta",
             "Self::check_delta(db, at, write.index())?;", ""),
            ("batch growth charges the successor commit and validated index delta",
             "batch.t, &batch.labels, write.index()", "batch.t, &batch.labels"),
            ("batch growth charges the successor commit and validated index delta",
             "checked_add(2 * WORD)?.checked_add(size)?", "checked_add(size)?"),
            ("a foreign version or uncovered section repair requires exact measurement",
             "entries.iter().any(|entry| entry.at != at.0)", "entries.iter().all(|entry| entry.at != at.0)"),
            ("a foreign version or uncovered section repair requires exact measurement",
             "head_sections(key).any", "head_sections(key).all"),
            ("a foreign version or uncovered section repair requires exact measurement",
             "db.cut().basis.position()).0 == 0", "db.cut().basis.position()).0 != 0"),
            ("incremental measurement requires every staged event to survive lineage erasure",
             "for event in &events {", "for event in events.iter().take(1) {"),
            ("incremental measurement requires every staged event to survive lineage erasure",
             "!matches!(rtdb_fold_persisted::erasure::page_event_mask", "matches!(rtdb_fold_persisted::erasure::page_event_mask"),
            ("event growth consumes the stream reserve and checks every stored size",
             "std::mem::take(&mut self.reserve)", "0"),
            ("event growth consumes the stream reserve and checks every stored size",
             "event.stored_bytes().ok()? as u64", "event.stored_bytes().unwrap_or(0) as u64"),
            ("event growth consumes the stream reserve and checks every stored size",
             "sum.checked_add(event.stored_bytes().ok()? as u64)", "Some(sum)"),
            ("incremental admission requires an unchanged checkpoint base",
             "next.retained_floor() == db.retained_floor()", "true"),
            ("incremental admission requires an unchanged checkpoint base",
             "head.meta.index().addresses_signed_from() == db.head().meta.index().addresses_signed_from()", "true"),
            ("incremental admission requires an unchanged checkpoint base",
             "db.erases.ptr_eq(&next.erases)", "true"),
            ("incremental admission requires an unchanged checkpoint base",
             "db.erased.ptr_eq(&next.erased)", "true"),
            ("incremental admission requires an unchanged checkpoint base",
             "Arc::ptr_eq(db.head().snapshot().lineage_erasures(), head.snapshot().lineage_erasures())", "true"),
            ("an incremental write charges registers, addresses, batch and tables or falls back to measurement",
             "checked_add(registers)?.checked_add(3 * WORD)?", "checked_add(registers)?"),
            ("an incremental write charges registers, addresses, batch and tables or falls back to measurement",
             "limits_step::incremental_write(next.redefined(), write.renews_tables())", "true"),
            ("an incremental write charges registers, addresses, batch and tables or falls back to measurement",
             "self.charge_addresses(next)?;", ""),
            ("an incremental write charges registers, addresses, batch and tables or falls back to measurement",
             "self.charge_batch(db, next, write)?;", ""),
            ("an incremental write charges registers, addresses, batch and tables or falls back to measurement",
             "self.charge_tables(db, next, write)?;", ""),
            ("each changed table keeps its layout and charges stream growth against the successor",
             "identical_types(before.column_types(), after.column_types())", "true"),
            ("each changed table keeps its layout and charges stream growth against the successor",
             "before.declared_columns() == after.declared_columns()", "true"),
            ("each changed table keeps its layout and charges stream growth against the successor",
             "db.head().snapshot().placement(name) == head.snapshot().placement(name)", "true"),
            ("each changed table keeps its layout and charges stream growth against the successor",
             "append(next, name, after, rows)?", "append(db, name, before, rows)?"),
            ("each changed table keeps its layout and charges stream growth against the successor",
             "self.bytes = self.bytes.checked_add(growth)?;", ""),
            ("incremental streams require additive types, known fields and no redacted leg",
             "!types.values().all(additive)", "false"),
            ("incremental streams require additive types, known fields and no redacted leg",
             "self.fields.contains(field.name())", "true"),
            ("incremental streams require additive types, known fields and no redacted leg",
             "delta.view().has_redacted_leg(), known", "false, known"),
            ("the held tip must equal the expected successor",
             "Barrier::Held(tip == expected)", "Barrier::Held(true)"),
            ("only a matching barrier installs the fold and an uncertain barrier stops the journal",
             "self.db = next;\n                self.image = Some(image);", "self.db = next;"),
            ("only a matching barrier installs the fold and an uncertain barrier stops the journal",
             "self.stopped = true;\n                Err(match cause", "Err(match cause"),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("embedded-wal", law, original, (mutant,))

    def test_hold_lease_protocol_mutants(self):
        """\u00a72.10-H-d (H.8, H.12, H.16.1, H.18, H.19 G1, G2, G5, G11, U1, U2, U5): each law of the lease protocol rejects its mutant."""
        for shell, law, original, mutants in (
            ('hold-lease-settle', 'HG3\u2032 (c) a lease settles an instance it saw at or after the add, through its sent extent (REDESIGNED \u00a72.10-H.19 G1)',
             'fence_seen >= instance.added_at && through.0 >= sent_through.0',
             ('fence_seen == instance.added_at && through.0 >= sent_through.0', 'through.0 >= sent_through.0', 'fence_seen >= instance.added_at',
              # H.19 G1: case (c) requires the current generation (starves under slot churn)
              'fence_seen >= slot.gating_gen && through.0 >= sent_through.0',
              # H.19 G1: fence_seen compared with another instance's added_at
              'fence_seen >= other.added_at && through.0 >= sent_through.0')),
            ('hold-lease-settle', 'HG3 lease ends only after its sent extent settles and no recovery is due (\u00a72.10-H.1.2, H.19 U8)',
             'gate_w33_step::may_end(settled, last.0, *self.recovery_due.borrow())',
             ('gate_w33_step::may_end(settled, last.0, false)', 'gate_w33_step::may_end(settled, settled, *self.recovery_due.borrow())')),
            ('hold-lease-before-fence', 'HG3 an Opening lease cannot cover a writing log (\u00a72.10-H.8)',
             'Some(FenceLeaseState::Opening { .. }) => false,', ('Some(FenceLeaseState::Opening { .. }) => true,',)),
            ('hold-lease-settle', 'HG3\u2032 the generation moves only when the instance set changes, and the slot is never deleted (\u00a72.10-H.19.0, G1)',
             'if after != before {', ('if true {',)),
            ('hold-lease-settle', 'HC2 every instance has a fresh nonce compared in full (\u00a72.10-H.12)',
             "let nonce = super::fresh_uuid(entropy)?.into_bytes();", ("let nonce = [0; 16];",)),
            ('hold-lease-settle', 'HC2 every instance has a fresh nonce compared in full (\u00a72.10-H.12)',
             "self.nonce.get_or_init(|| nonce);", ("self.nonce.get_or_init(|| [0; 16]);",)),
            ('hold-lease-settle', 'HC2 every instance has a fresh nonce compared in full (\u00a72.10-H.12)',
             "let instance = *self.nonce.get().ok_or_else(fenced)?;", ("let instance = [0; 16];",)),
            ('hold-lease-settle', 'HG3 a renewal publishes the generation it read whenever it changed (\u00a72.10-H.19 G1)',
             'if gate_step::publish_generation(seen, view.gating_gen) {', ('if seen.is_none() {',)),
            ('hold-lease-settle', 'HG5 a member is gated only by instances its strict ancestors issued (\u00a72.10-H.19 G2)',
             '.filter(|instance| self.ancestors.contains(&instance.identity.issuer))', ('.filter(|_| true)',)),
            ('hold-lease-settle', 'H.19 U2 a lease opens over a lower epoch in any state and never over a newer tenure',
             'gate_w33_step::lease_opening(self.epoch, observed)', ('gate_w33_step::lease_opening(u64::MAX, observed)',)),
            ('hold-lease-settle', 'H.19 U2 a lease opens over a lower epoch in any state and never over a newer tenure',
             'let observed = previous.map(|(lease, tag)| (lease.epoch, lease.seq, tag));',
             ('let observed = previous.map(|(lease, tag)| (self.epoch, lease.seq, tag));',)),
            ('hold-lease-settle', 'H.19 U2 a lease opens over a lower epoch in any state and never over a newer tenure',
             'next.write(&self.store, self.family, self.stream, expected).await?',
             ('next.write(&self.store, self.family, self.stream, None).await?',)),
            ('hold-lease-settle', "H.19 U2 the family's retirement deletes the lease version that it read, and only of a stream with a spent id",
             'if !lineage(store, stream).await?.is_spent() { return Ok(false); }', ('',)),
            ('hold-lease-settle', "H.19 U2 the family's retirement deletes the lease version that it read, and only of a stream with a spent id",
             'Ok(store.delete_tagged(&lease_key(family, stream)?, &tag).await?.is_absent())',
             ('delete_lease(store, family, stream).await?;\n    Ok(true)',)),
            ('hold-lease-settle', "H.19 U2 a lease of a spent stream never holds up the last member's disposal, and every other lease does",
             'if !release_spent_lease(store, family, stream).await? { return Err(occupied()); }',
             ('return Err(occupied());', 'release_spent_lease(store, family, stream).await?;')),
            ('hold-lease-settle', 'H.19 U1 a ticket raises the sent extent before its guard is released',
             'last: Some(last),', ('last: None,', 'last: Some(Lsn(0)),',)),
            ('hold-lease-settle', 'H.19 U1 a ticket raises the sent extent before its guard is released',
             'self.sent_through.fetch_max(last.0, Ordering::AcqRel);', ('',)),
            ('hold-lease-before-fence', "HG3 each poll reads the member's lease before its state and checks a writing log at its tip (§2.10-H.8, H.19.3 HG3′)",
             'let lease = FenceLease::read(store, family, member).await?.map(|(lease, _)| lease);', ('let lease: Option<FenceLease> = None;',)),
            ('hold-lease-before-fence', "HG3 each poll reads the member's lease before its state and checks a writing log at its tip (§2.10-H.8, H.19.3 HG3′)",
             'log.state(member.into())', ('log.state(asker.into())',)),
            ('hold-lease-settle', "HG3 the descendant and hold instance reach the lease check at the fresh log tip (§2.10-H.1.2)",
             'issuer, instance, member, self.log().as_ref()', ('issuer, instance, issuer, self.log().as_ref()',)),
            ('hold-lease-settle', "HG3 the descendant and hold instance reach the lease check at the fresh log tip (§2.10-H.1.2)",
             'log.tip(member.into())', ('log.tip(asker.into())',)),
            ('hold-lease-before-fence', 'HG3 the slot is read before any ancestor mark, never in parallel (\u00a72.10-H.19 G5)',
             'let slot = SlotRecord::current(&self.store, self.family).await?;', ('let slot = SlotRecord::default();',)),
            ('root-publication-exclusive', 'H.18 a publication is added beside any instance; holds stay mutually exclusive (REDESIGNED \u00a72.10-H.19 U6: a standing hold answers Busy, never an instance beside it)',
             'if let Some(standing) = slot.standing_hold() {',
             ('if let Some(standing) = slot.instances.iter().find(|instance| false) {', 'if let Some(standing) = None::<&FenceInstance> {')),
            ('root-publication-exclusive', 'H.16.1 a Publishing instance gates every unit',
             'HeldUnits::All | HeldUnits::AllFor(_) => gating.all = true,', ('HeldUnits::All | HeldUnits::AllFor(_) => (),',)),
            ('root-publication-exclusive', "H.19 G2 the issuer settles only its strict descendants' streams, found after the instance was added",
             'let mut pending: Vec<Uuid> = lineage::children(store, issuer).await?.into_iter().collect();', ('let mut pending: Vec<Uuid> = vec![issuer];',)),
            ('hold-lease-settle', "HG3 a removed publication keeps every unit gated until its issuer's refreshed mark reaches it; a removed hold drops at once (REDESIGNED \u00a72.10-H.19 U5)",
             'if !drained(mark, published, flagged) { waiting.insert(issuer, published); }', ('',)),
            ('hold-lease-settle', "HG3 a removed publication keeps every unit gated until its issuer's refreshed mark reaches it; a removed hold drops at once (REDESIGNED \u00a72.10-H.19 U5)",
             'let flagged = mark.closed && owed_erase::of(&self.store, issuer).await?.is_some();', ('let flagged = mark.closed;',)),
            ('hold-lease-settle', "a lost database's places in the fence slot go only after its relatives are flagged and its mark is closed",
             'if !record_lost_erases(storage, lost).await? { return Ok(()); }', ('',)),
            ('hold-lease-settle', "a lost database's places in the fence slot go only after its relatives are flagged and its mark is closed",
             'closed.settle_instances(store, birth_records::lineage_of(store, database).await?).await', ('ForkFence::release_ended(store, database, database).await',)),
            ('hold-lease-settle', "only a closed mark, a lost one, or none of an unborn database lets a disposal be admitted",
             '&& !marks.is_left_open(storage.store().as_ref(), database).await? {', ('{',)),
            ('hold-lease-settle', "only a closed mark, a lost one, or none of an unborn database lets a disposal be admitted",
             'DisposalEnd::Unborn => return Ok(()),', ('DisposalEnd::Unborn | DisposalEnd::DeclaredLoss => return Ok(()),',)),
            ('hold-lease-settle', "a lost database's places in the fence slot go only after its relatives are flagged and its mark is closed",
             'UnconfirmedHolds::open(store, database, true).await?;\n            marks.close(store, lost).await?',
             ('marks.close(store, lost).await?', 'UnconfirmedHolds::open(store, database, false).await?;\n            marks.close(store, lost).await?')),
            ('hold-lease-settle', "an ended issuer's legal hold is on its record before it leaves the slot, and the same write closes the slot for the issuer",
             'let handed = recorded.as_ref().is_ok_and(|record| record.leaves_slot(&instance.identity));', ('let handed = true;',)),
            ('hold-lease-settle', "an ended issuer's legal hold is on its record before it leaves the slot, and the same write closes the slot for the issuer",
             'if after.closed { slot.closed.insert(issuer); }', ('',)),
            ('hold-lease-settle', "an ended issuer places no hold, no publication and no restore in a slot that is closed for it",
             'slot.admit(issuer)?;\n            if let Some(answer) = self.standing_answer(slot, identity) {', ('if let Some(answer) = self.standing_answer(slot, identity) {',)),
            ('hold-lease-settle', "an ended issuer places no hold, no publication and no restore in a slot that is closed for it",
             'slot.admit(issuer)?;\n            let queued =', ('let queued =',)),
            ('hold-lease-settle', "an ended issuer places no hold, no publication and no restore in a slot that is closed for it",
             'slot.admit(identity.issuer)?;', ('',)),
            ('hold-lease-settle', "a gate ignores an ended issuer's legal hold only as the record releases it, and gates what the record keeps",
             'if record.is_none() {', ('if false {',)),
            ('hold-lease-settle', "a gate ignores an ended issuer's legal hold only as the record releases it, and gates what the record keeps",
             'own.iter().filter(|instance| instance.is_of_hold())', ('std::iter::empty()',)),
            ('hold-lease-settle', "a gate ignores an ended issuer's legal hold only as the record releases it, and gates what the record keeps",
             'let units = if hold.units.is_empty() { HeldUnits::All } else', ('let units = if false { HeldUnits::All } else',)),
            ('hold-lease-settle', "a drop states whether somebody may have been told of a hold before its mark closes",
             'UnconfirmedHolds::open(store, ended.database(), told).await?;', ('',)),
            ('hold-lease-settle', "the cut names the pins of a lost database before they are released",
             'if step::pin_write_step(prior.pin_ids == pins.pin_ids, prior.complete, pins.complete) {', ('if false {',)),
            ('hold-lease-settle', "the pins of a lost database are released only where its cut is recorded",
             'let Some((cut, tag)) = self.tagged_lost_cut(database).await? else { return Ok(()) };\n            if self.name_and_release_pins', ('let Some((cut, tag)) = self.tagged_lost_cut(database).await? else { return Err(malformed_retirement()) };\n            if self.name_and_release_pins',)),
            ('hold-lease-settle', "a pass over a drop releases its holds only on the ruling of its order, read after the record",
             'let ruling = disposal_evidence::hold_ruling(store, inquiry).await?;', ('let ruling = HoldRuling::Decided { current: true };',)),
            ('hold-lease-settle', "a drop destroys nothing before its holds are released",
             "if collector_step::check_unconfirmed_holds(destroys, inquiry.mark.is_some()) && !self.release_holds(&inquiry).await? {", ('if false {',)),
            ('hold-lease-settle', "a drop destroys nothing before its holds are released",
             "matches!(verdict, DisposalVerdict::Gone(_)), matches!(verdict, DisposalVerdict::Retire(_)), matches!(verdict, DisposalVerdict::Sweep),", ("false, matches!(verdict, DisposalVerdict::Retire(_)), false,",)),
            ('hold-lease-settle', "a hold that was handed over late asks for the decision too",
             'Ok(_) | Err(_) => { self.release_holds(&inquiry).await?; }', ('Ok(_) => {} Err(_) => { self.release_holds(&inquiry).await?; }',)),
            ('hold-lease-settle', 'the ruling of a drop is current once the expected version is known',
             'Some(_) => fork_fence::HoldRuling::Decided { current: true }', ('Some(_) => fork_fence::HoldRuling::Decided { current: false }',)),
            ('hold-lease-settle', "a decision is written only over the version it was judged on",
             'record.stored(store, tag.as_ref()).await', ('record.stored(store, None).await',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_settled_member_replays_its_own_prefix_under_its_family(self):
        law = 'H.15.9 each member is read under its own record protection (§2.10-H.15.9)'
        for original, mutant in (
            ('self.read_settled_member(member, through).await?;', 'self.read_settled_member(issuer, through).await?;'),
            ('!hold_step::same_family(lineage.as_u128(), family.as_u128())', 'hold_step::same_family(lineage.as_u128(), family.as_u128())'),
            ('RecordCodec::new(member,', 'RecordCodec::new(self.options.database,'),
            ('self.options.record_keys.protection(member, family)', 'self.options.record_keys.protection(self.options.database, family)'),
            ('self.options.record_keys.protection(member, family)', 'self.options.record_keys.protection(member, member)'),
            ('member, self.options.masking_marks.clone()', 'self.options.database, self.options.masking_marks.clone()'),
            ('self.options.units.units().clone(), member,', 'self.options.units.units().clone(), self.options.database,'),
            ('self.options.adapter_receipt_retention, through, None,', 'self.options.adapter_receipt_retention, Lsn(0), None,'),
            ('.await.map_err(ReplayError::into_anomaly)?;', '.await.ok();'),
        ):
            self.check_rejected_replacements('hold-capture-remote-seat', law, original, (mutant,))

    def test_hold_orchestration_switch_mutants(self):
        """\u00a72.10-H-f (H.2, H.15.3-H.15.9, H.19 G2, G3, G4, U6): each law rejects its mutant."""
        for shell, law, original, mutants in (
            ('hold-fence-cas-binds-decision', "HC2 Granted{v} is reached only from Captured, by the instance's own identity (§2.10-H.2.3)",
             '|phase| *phase == FencePhase::Captured, FencePhase::Granted { v }',
             ('|_| true, FencePhase::Granted { v }',)),
            ('hold-fence-cas-binds-decision', "HC2 a turn's close never removes a Granted{v} instance (§2.10-H.2.2, H.2.3)",
             '                && matches!(instance.phase, FencePhase::Arming | FencePhase::Capturing | FencePhase::Captured)));',
             ('                && true));',)),
            ('hold-fence-ticket-follows', "H.15.4 the instance's ticket is updated by CAS, below Granted only (§2.10-H.15.4)",
             'instance.ticket = Some(ticket);',
             ('let _ = ticket;',)),
            ('hold-sibling-issuers', 'G3 a hold becomes its publication by its full identity, never by v alone (§2.10-H.19 G3, G4)',
             "instance.identity == identity && from(&instance.phase)",
             ("from(&instance.phase)",)),
            ('hold-sibling-issuers', 'U6 a hold of another issuer queues the request once, with no gating change (§2.10-H.19 U6)',
             'fork_fence_step::standing_action(owner != issuer, queued, superseded)',
             ('fork_fence_step::standing_action(false, queued, superseded)',)),
            ('hold-sibling-issuers', 'U6 a create is admitted only while the queue is empty or headed by this request (§2.10-H.19 U6)',
             '&& !head.is_create(issuer, request)',
             ('&& false',)),
            ('hold-sibling-issuers', 'U6 a queue head that did not create within TURN_CAP + X8 of its first sight is removed (§2.10-H.19 U6)',
             'fork_fence_step::queue_turn(claimed, deadline, now)',
             ('fork_fence_step::queue_turn(true, deadline, now)',)),
            ('hold-sibling-issuers', 'ordinary queue progress is part of the slot CAS for a hold create',
             'slot.advance_fence_queue(now_micros(), Some((issuer, request)))',
             ('false',)),
            ('hold-fork-issuer-commits', "HG5 the issuer's own appends are never gated by its own instances (§2.10-H.19 G2)",
             'filter(|instance| self.ancestors.contains(&instance.identity.issuer))',
             ('filter(|instance| true)',)),
            ('root-publication-exclusive', "H.19 G4 a committed hold becomes its mark's publication in one CAS: a fresh instance gating every unit (§2.10-H.19 G4, U5)",
             ("instance: super::fresh_uuid(store.keys().entropy().as_ref())?.into_bytes(),\n"
              "                    ..hold.identity"),
             ("..hold.identity",)),
            ('root-publication-exclusive', "H.19 G4 a committed hold becomes its mark's publication in one CAS: a fresh instance gating every unit (§2.10-H.19 G4, U5)",
             'held: HeldUnits::AllFor(units), subtree: hold.subtree, coordinator: None, ticket: None,',
             ('held: hold.held, subtree: hold.subtree, coordinator: None, ticket: None,',
              'held: HeldUnits::All, subtree: hold.subtree, coordinator: None, ticket: None,')),
            ('root-publication-exclusive', "A serial erase publishes its exact mirror after ledger refresh and checks the applied position before acknowledgement",
             'self.erasure_work().refresh_ledgers().await?;\n        self.publish_exact_mirror();',
             ('self.publish_exact_mirror();', 'self.erasure_work().refresh_ledgers().await?;',)),
            ('root-publication-exclusive', "H.19 G4 a stopped N = 1 writer's committed hold becomes its publication before the owed entry publishes (§2.10-H.19 G4)",
             'fence.publish_hold(self.store.as_ref(), |phase| phase.is_hold(), position).await?;',
             ('let _ = position;',)),
            ('root-publication-exclusive', "H.19 G4 a successor settles the stopped writer's hold before its owed entry publishes (§2.10-H.19 G4)",
             "self.settle_previous_family_hold(writer_epoch).await?;\n            self.erasure_work().finish_owed_erasure().await\n        }.await;",
             ("\n            self.erasure_work().finish_owed_erasure().await?;\n            self.settle_previous_family_hold(writer_epoch).await\n        }.await;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for shell, law, original, mutants in (
            ('hold-no-rest', "H.2.1 the front's hold write and its recovery hooks are gone (§2.10-H.2.1)",
             "pub(in crate::pipeline) async fn reclaim_bound_page(",
             ("pub(crate) async fn recover_scoped_hold() {}\n"
              "\n"
              "    pub(in crate::pipeline) async fn reclaim_bound_page(",)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)

    def test_keeper_tenure_and_lineage_are_scoped_to_the_request(self):
        self.check_rejected_replacements(
            "recovery-certificate", "both regional lineage readers check the domain before opening the founder",
            "require_domain(self.generations.domain(), bucket)?;", ("",), occurrences=2,
        )
        for law, original, mutant in (
            ("lineage handoff reads a settled grant and admits its reader before checking bucket liveness",
             "self.witness.live_bucket(&self.cell, bucket).await?;\n        self.keys.source_lineage(bucket).await",
             "self.keys.source_lineage(bucket).await"),
            ("a writer tenure is stated only from a packet that the log verified as committed",
             "packet.verify(log).map_err(StorageRefusal::anomaly)?;", ""),
            ("a writer tenure is stated only from a packet that the log verified as committed",
             "through: packet.last().0,", "through: u64::MAX,"),
            ("recorded and read tenure statements both pass the same identity and cut check",
             "record_step::tenure_holds(self.epoch.get(), epoch.get(), self.first, self.through, through)", "true"),
            ("recorded and read tenure statements both pass the same identity and cut check",
             "statement.check(domain, database, epoch, through)?;\n        Ok((statement, key))", "Ok((statement, key))"),
            ("recorded and read tenure statements both pass the same identity and cut check",
             "if self.keys.open(&signed).is_none() {", "if false {"),
            ("the half-open tenure keeps the endpoints and the keys of the accepted statements",
             "rtdb_storage_encoding::counter::next_u64(statement.through,", "rtdb_storage_encoding::counter::next_u64(through,"),
            ("the half-open tenure keeps the endpoints and the keys of the accepted statements",
             "(tenure.start, tenure.end), (statement.first, end),", "(tenure.start, tenure.end), (statement.first, tenure.end),"),
            ("the half-open tenure keeps the endpoints and the keys of the accepted statements",
             "start: statement.first,", "start: through,"),
            ("the half-open tenure keeps the endpoints and the keys of the accepted statements",
             "record_step::tenure_result_step(proven, refused)", "record_step::tenure_result_step(proven, None)"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_surviving_recovery_holds_after_a_changed_loss_view(self):
        for law, original, mutants in (
            ("control surviving evidence checks the exact settled loss and reopens its Cell witness after the partner check",
             "checked.database.bucket == bucket", ("true",)),
            ("control surviving evidence checks the exact settled loss and reopens its Cell witness after the partner check",
             "checked.checked_root == request.replacement.as_ref().map(|proof| proof.binding.replacement_birth_digest)",
             ("true", "checked.checked_root == checked.checked_root")),
            ("control surviving evidence checks the exact settled loss and reopens its Cell witness after the partner check",
             "proof.verify(current.cell_cut(), &view, &self.cell, proof.binding.replacement_database, root, signer)?;", ("",)),
            ("Control judges the loss destination and binds the replacement to the source census before installing",
             "loss.partner_region == self.region", ("true",)),
            ("Control judges the loss destination and binds the replacement to the source census before installing",
             "require_replacement(cut, replacement)?;", ("", "require_replacement(cut, source)?;")),
            ("the replacement check uses the entire manifest and actual database identifier",
             "cut.manifest().names(replacement)", ("false",)),
            ("the recovery node judges the same destination and replacement before opening the source",
             "require_replacement(&cut, *replacement)?;", ("", "require_replacement(&cut, *source)?;")),
            ("the loss fence needs a live request and a receipt covering that loss before witness confirmation",
             "loss_step::grant_live(view.now.0, admitted.reader_expires_at.0)", ("true",)),
            ("the loss fence needs a live request and a receipt covering that loss before witness confirmation",
             "receipt.fence.loss == *loss, admitted.reader_expires_at.0, receipt.expires_at.0",
             ("true, admitted.reader_expires_at.0, receipt.expires_at.0", "receipt.fence.loss == *loss, receipt.expires_at.0, receipt.expires_at.0")),
            ("the loss fence needs a live request and a receipt covering that loss before witness confirmation",
             "verify.await.map_err(Anomaly::with_prior_use_unknown)?;", ("verify.await?;",)),
            ("surviving evidence checks the exact settled loss and reopens its Cell witness after checking the image",
             "require_same_loss_view(&first, &view)?;", ("",)),
            ("a fenced database cut opens the latest exact manifest and checks the settled generation, judging no time",
             "!cell_step::manifest_selected(Some(&manifest_digest), &cut.digest())",
             ("false", "!cell_step::manifest_selected(Some(&cut.digest()), &cut.digest())")),
            ("a fenced database cut opens the latest exact manifest and checks the settled generation, judging no time",
             "!cell_step::manifest_selected(view.latest.as_ref(), &verified.digest())", ("false",)),
            ("surviving image opening requires a checked loss cut in its exact partner region",
             "self.region() != selected.fence().loss.partner_region", ("false",)),
            ("a read of the certified cut demands the qualified service and answers only a verified cut",
             'verify_latest_cell_cut(&certificate, lost_cell, &view)?', ('view.unverified(&certificate)',)),
            ("a changed Cell head, manifest or fence withholds the surviving evidence",
             "first.writer == current.writer", ("true", "first.writer == first.writer")),
            ("a changed Cell head, manifest or fence withholds the surviving evidence",
             "first.now.0, current.now.0", ("current.now.0, current.now.0", "current.now.0, first.now.0")),
            ("a changed Cell head, manifest or fence withholds the surviving evidence",
             'loss_step::Recheck::Changed => Err(recovery_unavailable("The Cell recovery observation changed during the certificate read")),',
             ("loss_step::Recheck::Changed => Ok(()),",)),
            ("coverage and its fence come from one read of the Cell record, and its live buckets from later reads",
             "record.view(now, live))))", ("record.view(now, Vec::new()))))",)),
            ("the witness takes only the pass of its barrier over the newest point, so no publication drops a cut",
             "manifest.certified_here().cloned().collect(), previous.as_ref())? != *manifest",
             ("manifest.certified_here().cloned().collect(), None)? != *manifest",)),
            ("the witness takes only the pass of its barrier over the newest point, so no publication drops a cut",
             "if self.latest.as_ref().map(|latest| latest.digest) != over {", ("if false {",)),
            ("the witness takes only the pass of its barrier over the newest point, so no publication drops a cut",
             "publish_precheck(manifest.digest()? == digest, manifest.barrier)", ("publish_precheck(true, manifest.barrier)",)),
            ("the witness takes only the pass of its barrier over the newest point, so no publication drops a cut",
             "(latest.digest == digest, latest.before)", ("(true, latest.before)", "(latest.digest == digest, record.head)")),
            ("the witness takes only the pass of its barrier over the newest point, so no publication drops a cut",
             "one_lives(&judged)?;", ("",)),
            ("the witness takes only the pass of its barrier over the newest point, so no publication drops a cut",
             "record.publish_manifest(manifest, digest, over, &live, now)", ("record.publish_manifest(manifest, digest, None, &live, now)",)),
            ("the Cell record numbers each barrier above every one before it, and no clock does",
             "record.barriers = next.get();", ("",)),
            ("certified database projections carry the live bucket end and witness time of the verifying view",
             "    cut.check_live(live, now)?;\n", ("",)),
            ("a destroyed bucket leaves its page and is never registered there again",
             "record_step::bucket_registration(registered, page.holds_epoch(bucket), page.closed(bucket))",
             ("record_step::bucket_registration(registered, page.holds_epoch(bucket), false)",)),
            ("an ambiguous witness put counts as applied only when the next version holds its exact bytes",
             "(current.version.get(), current.value == value)", ("(current.version.get(), true)", "(next, current.value == value)")),
            ("an ambiguous witness put counts as applied only when the next version holds its exact bytes",
             "let Ok(read) = registers.get(key).await else {", ("let Ok(read) = registers.get(other_key).await else {",)),
            ("exact exposure retries precede refusal of stale or conflicting revisions",
             "named.cut == record.cut, named.region == record.region, named.fence == record.fence",
             ("true, named.region == record.region, named.fence == record.fence", "true, true, true")),
            ("only the settled loss and generation supply the exposure reader",
             "cell_step::cut_retained(cut.covered_version, live.restorable_floor.0)", ("cell_step::cut_retained(cut.covered_version, 0)",)),
            ("a settled birth is checked under the recorded Control that signed it",
             "self.history.certified_key(&installed.control).await?", ("self.signer.public_key().clone()",)),
            ("a recovery bucket is destroyed and closed only on a keeper round past its expiry",
             "DeadlineVerdict::NotYet | DeadlineVerdict::Undetermined => None,",
             ("DeadlineVerdict::Undetermined => Some(Self(live.bucket.clone())),\n            DeadlineVerdict::NotYet => None,",)),
            ("only a keeper round past the bucket expiry rules out the newest recovery publication",
             "DeadlineVerdict::Past => Ok(None),",
             ("DeadlineVerdict::Past | DeadlineVerdict::Undetermined => Ok(None),",)),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, mutants)

    def test_typed_register_iam_uses_the_mounted_namespace(self):
        for law, original, mutant in (
            (
                "cell admin authority declares the cell scope",
                "Self::CellCreateOnly | Self::CellMutable | Self::CellAdmin | Self::CellTrustCreateOnly => ScopeKind::Cell,",
                "Self::CellCreateOnly | Self::CellMutable | Self::CellAdmin | Self::CellTrustCreateOnly => ScopeKind::Pool,",
            ),
            (
                "the policy uses the managed bucket root and the physical register mount",
                "RegisterSpace::physical_prefix(&StorageRoot::root())",
                'RegisterSpace::physical_prefix(&StorageRoot::parse("another-tenant").unwrap())',
            ),
            (
                "all typed register denies reach the qualified typed namespace",
                'format!("{}/{}/*", managed_register_prefix(), RegisterNamespace::ROOT)',
                'format!("{}/*", RegisterNamespace::ROOT)',
            ),
            (
                "register object and list paths retain the mounted prefix, scope slot and exact selection",
                'format!("{mount}/{before_scope}{binding}{after_scope}{selection}")',
                'format!("{before_scope}{binding}{after_scope}{selection}")',
            ),
        ):
            self.check_rejected_replacements("typed-register-namespace", law, original, (mutant,))

    def test_sealing_cannot_reuse_the_creation_assignment(self):
        shell = "keyring-lease"
        law = "every assignment after creation leases the ring even when its ordinal already exists"
        self.check_rejected_replacements(shell, law, "if objects.created {", (
            "if objects.created && !objects.ordinals.contains_key(name) {",
            "if objects.created && objects.ordinals.len() < 2 {",
        ))
        self.check_rejected_replacements(shell, law, "self.keyrings.lease(object, seal).await?", ("objects.first_assignment.clone()",))
        self.check_rejected_replacements(
            shell, "a failed draw installs no publication identity",
            "rtdb_effects::entropy::uuid_from(self.keyrings.entropy().as_ref())",
            ("Ok([0; 16])", "rtdb_effects::entropy::uuid_from(rtdb_effects::system::entropy().as_ref())"),
        )

    def test_reader_authority_follows_ciphertext_and_expires_at_use(self):
        for law, original in (
            ("prepared reads acquire their opening after the ciphertext", "let sealed = read.await?;"),
            ("range reads acquire their opening after the ciphertext", "let sealed = source.read_range(key, header.physical(&frames)).await?;"),
            ("stream comparison reacquires per ciphertext window", "\n            let sealed = source.read_range(key, header.physical(&chunks)).await?;"),
            ("chunk reads check cached and fresh authority", "lease.live().then_some(ring)"),
            ("chunk reads check cached and fresh authority", "opening.current(self.object)?"),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, ("",))
        self.check_rejected_replacements(
            "keyring-lease", "each synchronous opening rechecks at release", "keyring.current(object)?;", ("",), occurrences=3,
        )

    def test_a_cache_keeps_and_serves_by_the_proved_step(self):
        for law, original, mutant in (
            ("every hit on a decoded page asks its lease",
             "cached.lease.admits(storage, key)\n",
             "true\n"),
            ("every hit on a decoded page asks its lease",
             "cached.lease.admits(storage, &self.key), cached.object_digest == digest,",
             "true, cached.object_digest == digest,"),
            ("every hit on a decoded section asks its lease",
             "cached.lease.admits(storage, &object.key) && ",
             ""),
            ("what is decoded is kept only if nothing was erased since its read began",
             "if keeps(Brought { live: live(), unrevoked: current.count() == generation, vacant: true }) { publish(); }",
             "publish();"),
            ("a disk copy that was forgotten is never found again",
             "outlives(seq, self.tombstones.get(key).copied())",
             "!self.tombstones.contains_key(key) || seq > 0"),
            ("opened bytes are kept only if nothing was erased since their read began",
             "live: evidence.lease.live(), unrevoked: Arc::ptr_eq(&state.revocation, &insertion.0), vacant: state.entries.get(key).is_none(),\n            };\n            if !keeps(brought) ",
             "live: evidence.lease.live(), unrevoked: true, vacant: state.entries.get(key).is_none(),\n            };\n            if !keeps(brought) "),
            ("spilled bytes are kept only as the proved step says",
             "if keeps(brought) { state.spilled.insert(key, spilled); }",
             "state.spilled.insert(key, spilled);"),
        ):
            self.check_rejected_replacements("plaintext-egress", law, original, (mutant,))

    def test_every_seal_names_its_place(self):
        for law, original, mutant in (
            ("a unit's pages are sealed for the object's name and the locator of its key",
             ".with_str(object.as_str()).with_part(locator)",
             ".with_str(object.as_str())"),
            ("a held answer is sealed for its own key",
             "Binding::new(\"rtdb/held-answer\").with_str(key.as_str())",
             "Binding::new(\"rtdb/held-answer\")"),
            ("a scratch block is sealed for its file and its index",
             "        .with_u64(file_id)\n        .with_u64(block_index)",
             "        .with_u64(block_index)"),
            ("a portable record is sealed for its kind and its key",
             "            .with_str(self.record_tag)\n            .with_u64(u64::from(key_id));",
             "            .with_u64(u64::from(key_id));"),
            ("a portable record says of each context whether it is there",
             "binding = binding.with_part(&[u8::from(context.is_some())]);",
             ""),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_an_outline_is_served_under_its_lease(self):
        for law, original, mutant in (
            ("a hit on the outline of a run asks its lease and its digest",
             "held.digest == self.digest && held.lease.admits(self.storage, self.key)",
             "held.digest == self.digest"),
        ):
            self.check_rejected_replacements("plaintext-egress", law, original, (mutant,))

    def test_publication_requires_the_configured_home(self):
        for law, original, mutant in (
            ("a live directory cannot supply a publication capability",
             'Source::Live { .. } => None,\n            #[cfg(feature = "key-home")]',
             'Source::Live { .. } => Some(()),\n            #[cfg(feature = "key-home")]'),
            ("a publication borrows exactly the configured keyrings",
             "Source::Home(rings) => Some(rings),", "Source::Home(_) => None,"),
            ("a lease checks publication capability before touching the cache",
             "self.require_publication()?;", ""),
            ("a ring checks publication capability before using an identity",
             "self.keyrings.require_publication()?;", ""),
            ("publication ownership compares the two underlying homes",
             "std::ptr::eq(left.lineages.home(), right.lineages.home())",
             "std::ptr::eq(left.lineages.home(), left.lineages.home())"),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_only_absence_allows_a_secondary_lookup(self):
        for law, original, mutant in (
            ("only a puncture becomes a tombstone on key home reads",
             "other => leases::ReadFailure::Other(other),", "_ => leases::ReadFailure::Punctured,"),
            ("a lease uses the same slot classification as the primary",
             "home_slot(secrets.home().read(&path(self.lineage)).await)", "home_slot(Ok(None))"),
            ("only a primary absence reaches the bounded secondary lookup",
             "leases::Held::Destroyed => return Ok(Held::Retired),", "leases::Held::Destroyed => {}"),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_pool_and_session_key_addresses(self):
        for law, original, mutant in (
            ("the granted directory uses the purpose and the supplied cell and pool",
             "directory_step::pool_directory(self.name, cell, pool)", "directory_step::pool_directory(self.name, pool, cell)"),
            ("the generation path uses that directory and the entire decimal version",
             "&version.to_string()", "&(version as u32).to_string()"),
            ("session keys use the session purpose",
             "PoolKeys::new(&SESSION_STATE,", "PoolKeys::new(&crate::pool_keys::POOL_SIGNER,"),
            ("session stage widens the generation and forwards the same operation",
             "self.keys.stage(u64::from(id))", "self.keys.open(u64::from(id))"),
            ("session open widens the generation and forwards the same operation",
             "self.keys.open(u64::from(id))", "self.keys.stage(u64::from(id))"),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_a_key_is_taken_only_for_its_place(self):
        for law, original, mutant in (
            ("a stored token key is taken only as the generation of its name",
             "if key.generation() != KeyName::token(self.domain, number) {\n            return Err(invalid_metadata());",
             "if false {\n            return Err(invalid_metadata());"),
            ("a token key is unwrapped only for its own domain",
             "if key.generation.space != self.domain {\n            return Err(invalid_metadata());",
             "if false {\n            return Err(invalid_metadata());"),
            ("a pool key is wrapped for its purpose and its path",
             "pool_keys_step::wrapping_context(self.purpose.context_start(), self.domain.as_bytes(), path.as_bytes())",
             "self.purpose.context_start().to_vec()"),
            ("the KMS opens only the ciphertext of this purpose under the same path",
             "self.kms.unwrap(&self.context(path), ciphertext).await",
             "self.kms.unwrap(&self.context(path), wrapped).await"),
            ("the primary answer retains its state and live envelope",
             "Held::Retired => Slot::Retired,",
             "Held::Retired => Slot::Absent,"),
            ("only a draw request reaches entropy and a create uses the same generation",
             "Prepare::Punctured => return Err(Error::Punctured),",
             "Prepare::Punctured => {},"),
            ("the primary decides whose key to return and both refusals survive",
             "pool_keys_step::resolve(settled.won, key, slot(settled.held))",
             "pool_keys_step::resolve(true, key, slot(settled.held))"),
            ("a remembered row is given only under the tag that it was read with",
             ".filter(|(held, _)| held == tag)",
             ""),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_what_is_remembered_ends(self):
        for law, original, mutant in (
            ("a verified password is remembered for its time and not longer",
             "password_step::is_spent(age, self.ttl.as_nanos())",
             "password_step::is_spent(age, self.ttl.as_nanos() * 2)"),
            ("a remembered password is of one stored hash",
             "        hasher.update(encoded);\n",
             ""),
            ("decoded definitions are used again only while every lease under them runs",
             "pool.budget().fill_generation() == entry.fill_generation\n                    && entry.leases.iter().all(|(key, lease)| lease.admits(pool, key))",
             "pool.budget().fill_generation() == entry.fill_generation"),
        ):
            self.check_rejected_replacements("plaintext-egress", law, original, (mutant,))

    def test_a_whole_read_ends_where_the_provider_says(self):
        for law, original, mutant in (
            ("a whole read ends where the provider says that the object ends",
             "let size = self.store.head_fresh(key).await?.size;\n        let size = usize::try_from(size).map_err(|_| self.budget.limit_error(usize::MAX))?;\n        let allocation = self.fetch_whole(key, size, |bytes| self.reserve(bytes)).await?;",
             "let size = self.store.head(key).await?.size;\n        let size = usize::try_from(size).map_err(|_| self.budget.limit_error(usize::MAX))?;\n        let allocation = self.fetch_whole(key, size, |bytes| self.reserve(bytes)).await?;"),
            ("a whole read under another budget ends where the provider says",
             "let size = self.store.head_fresh(key).await?.size;\n                let size = usize::try_from(size).map_err(|_| self.budget.limit_error(usize::MAX))?;\n                let allocation = self.fetch_whole(key, size, |bytes| reserve_from(fallback, bytes)).await?;",
             "let size = self.store.head(key).await?.size;\n                let size = usize::try_from(size).map_err(|_| self.budget.limit_error(usize::MAX))?;\n                let allocation = self.fetch_whole(key, size, |bytes| reserve_from(fallback, bytes)).await?;"),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_a_token_opens_only_at_its_place(self):
        for law, original, mutant in (
            ("a token is read only as one of the reader's database and purpose",
             "let (generation, record) = token_place::read(&self.database, &purpose::<P>(), bytes).ok_or_else(P::invalid)?;",
             "let (generation, record) = token_place::read(&[0; 16], &purpose::<P>(), bytes).ok_or_else(P::invalid)?;"),
            ("the seal of a token authenticates its database and its generation",
             "Binding::new(P::PURPOSE).with_part(&self.database).with_u64(generation)",
             "Binding::new(P::PURPOSE).with_part(&self.database)"),
            ("a token opens only under the generation that it names",
             "if stored_generation != generation {",
             "if stored_generation > generation {"),
            ("a page token at its sealed end is refused before its contents are compared",
             "if !lasts(now.0, expires_at) {\n        return Err(page_token_expired());",
             "if false {\n        return Err(page_token_expired());"),
            ("a page is resumed only by the reading identity that it was sealed for",
             'if !of_reader(&basis.database_id(), &db) {\n        return Err(invalid());\n    }\n    Ok(PageToken {',
             'Ok(PageToken {'),
            ("an opened claim is of the reader's database",
             'if !of_reader(&evidence.basis.database_id(), database_id.as_bytes()) {',
             'if false {'),
            ("an unscoped claim is of the reader's database",
             "if !of_reader(&evidence.basis.database_id(), database_id.as_bytes()) {",
             "if false {"),
            ("a token key that a store returns is of the generation that was asked",
             "if material.generation != number {\n        return Err(invalid_metadata());",
             "if false {\n        return Err(invalid_metadata());"),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_a_copy_is_never_the_last_word(self):
        for law, original, mutant in (
            ("a read over the tiers believes a copy only as the proved step says",
             "Err(error) if !stands(from_copy(&error)) => {", "Err(Error::CorruptUnit { .. }) => {"),
            ("a read over the tiers believes a copy only as the proved step says",
             "self.forget(key).await?;\n                read(ByteSource::Direct", "read(ByteSource::Direct"),
            ("a unit is forgotten in the NVMe cache and in its read tiers",
             "if let Some(cache) = &self.nvme { cache.forget(key); }", ""),
            ("a unit is forgotten in the NVMe cache and in its read tiers",
             "if let Some(tiers) = self.tiers(key) { tiers.forget(key).await; }", ""),
            ("both local caches return only verified plaintext and propagate refusals that stand",
             "match unless(opened, |error| !stands(from_copy(error)))? {",
             "match unless(opened, |_| true)? {"),
            ("both local caches return only verified plaintext and propagate refusals that stand",
             "Some(Opened::Mismatched) | None => Ok(None),",
             "Some(Opened::Mismatched) | None => Err(digest_mismatch(key)),"),
            ("both local caches return only verified plaintext and propagate refusals that stand",
             "Some(Opened::Verified(plaintext)) => Ok(Some(plaintext)),",
             "Some(Opened::Verified(_)) => Ok(None),"),
            ("an NVMe copy that is not believed gives way to the next tier",
             "if opened.is_none() { cache.forget(key); }", ""),
            ("a local copy that is not believed gives way to the next tier",
             "tiers.forget(key).await;\n        }\n        self.open_expecting_beyond(tiers, key, expected).await",
             "}\n        self.open_expecting_beyond(tiers, key, expected).await"),
            ("a local copy that is not believed gives way to the next tier",
             "self.open_expecting_beyond(tiers, key, expected).await",
             "self.open_expecting_beyond(None, key, expected).await"),
            ("a scan window that is not believed is forgotten and read again",
             "store.forget(&key).await?;\n        }\n        store.get_reserved_scan_range_with_length",
             "}\n        store.get_reserved_scan_range_with_length"),
            ("a key that a copy names and that does not serve is the copy's word",
             "Error::UnitKeyMissing { .. } | Error::ForeignKeyring { .. } | Error::PermissionDenied { .. }", "Error::UnitKeyMissing { .. }"),
            ("a view that no base page proved is placed by the provider's header",
             "Some(header) => Some(self.header_of_source(UnitSource::View(view)).await? == header),",
             "Some(_) => Some(true),"),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_chunk_sealers_cannot_cache_an_earlier_lease_check(self):
        guard = "let Some(ring) = lease.current() else { return Ok(None) };"
        self.check_rejected_replacements(
            "keyring-lease", "each unit chunk obtains its key only under a current write lease",
            guard, (guard.replace("lease.current()", "cached_keyring"),),
        )
        read = "source.read_exact(&mut buffer)?;"
        lookup = (
            "let Some(material) = keys.chunk_key(entry.page, code_of(entry.code), &header.salt)\n"
            "                .map_err(FrameError::Key)? else {\n"
            "                return Ok(Err(LeaseStopped));\n"
            "            };"
        )
        self.check_rejected_replacements(
            "keyring-lease",
            "the shared frame writer checks the chunk key after reading and stops before encryption if the lease ended",
            f"{read}\n            {lookup}", (f"{lookup}\n            {read}",),
        )

    def test_unit_sealing_renews_and_checks_the_completed_bytes(self):
        for law, original, replacement in (
            ("in-memory sealing renews each attempt and publishes only a completed unit",
             "assigned = self.keys.renewed(key, assigned).await?;", ""),
            ("file sealing renews each attempt",
             "assigned = self.keys.renewed(name.key(), assigned).await?;", ""),
            ("a file attempt drops incomplete output and publishes only a completed unit",
             "rtdb_blob::publish::verify_source(name, &bytes, sealed.sealed_digest, sealed.sealed_length)?;", ""),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (replacement,))
        self.check_rejected_replacements(
            "erasure-removal", "the only local source of a stored unit is a sealed scratch file",
            "parent: &Path, file: &rtdb_scratch::ScratchFile, name: &ObjectKey,",
            ("parent: &Path, file: &std::fs::File, name: &ObjectKey,",),
        )

    def test_ended_file_seal_cannot_keep_its_tempfile(self):
        call = """let sealed = match unit::seal_stream(assigned, seal, name, &layout, reader, &mut output)? {
            Ok(sealed) => sealed,
            Err(ended) => return Ok(Err(ended)),
        };"""
        self.check_rejected_replacements(
            "keyring-lease", "a file attempt drops incomplete output and publishes only a completed unit",
            call, (call.replace("return Ok(Err(ended))", "unit::StreamSeal { sealed_digest: [0; 32], sealed_length: 0, plaintext_digest: [0; 32] }"),),
        )

    def test_ended_assignment_cannot_renew_without_a_key_home_read(self):
        renewal = "self.keyrings.fresh_assignment(object, assigned.seal).await"
        self.check_rejected_replacements(
            "keyring-lease", "an ended assignment renews from an uncached read of the same ring", renewal,
            ("Ok(assigned)", renewal.replace("assigned.seal", "self.seal(0)")),
        )
        self.check_rejected_replacements(
            "keyring-lease", "a fresh assignment starts its lease before reading the same ring", ("let own = self.now().saturating_add(L_KEY);\n"
                                                                                                  "            let (keyring, opener) = self.read_to_lease(object, seal).await?;\n"
                                                                                                  "            let until = ends_by(own, opener);\n"
                                                                                                  "            if runs(self.now(), until) {"),
            (("let own = self.now().saturating_add(L_KEY);\n"
              "            let (keyring, opener) = self.read_to_lease(object, seal).await?;\n"
              "            let until = own;\n"
              "            if runs(self.now(), until) {"), ("let (keyring, opener) = self.read_to_lease(object, seal).await?;\n"
              "            let own = self.now().saturating_add(L_KEY);\n"
              "            let until = ends_by(own, opener);\n"
              "            if runs(self.now(), until) {"), ("let own = self.now().saturating_add(L_KEY);\n"
              "            let (keyring, opener) = self.read_to_lease(object, seal).await?;\n"
              "            let until = ends_by(own, opener);\n"
              "            if true {"),),
        )

    def test_a_lineage_register_changes_by_one_swap_and_keeps_a_spent_id(self):
        for law, original, mutant in (
            ("disposal leaves nothing but the spent id in the register",
             "*lineage = Lineage::default();", ""),
            ("disposal leaves nothing but the spent id in the register",
             "Ending::Held => Err(still_linked()),", "Ending::Held => Ok(false),"),
            ("a birth is refused for a spent id and for one whose birth was refused for good",
             "edit: self.child_edit, edges: !self.edges.is_empty(),", "edit: self.child_edit, edges: false,"),
            ("a lineage register changes only by a swap of the revision that was read",
             "Some(tag) => matches!(store.replace(&key, tag, bytes).await?, ReplaceOutcome::Replaced(_)),",
             "Some(_) => { store.write(&key, bytes).await?; true }"),
            ("a lineage register changes only by a swap of the revision that was read",
             "body::written(fresh_uuid(entropy)?, lineage)",
             "body::written(Uuid::from_u128(1), lineage)"),
            ("a birth is refused for a spent id and for one whose birth was refused for good",
             "pub fn birth_refused(&self) -> bool { self.membership().refused_for_good() }",
             "pub fn birth_refused(&self) -> bool { self.unlinked }"),
            ("a birth is refused for a spent id and for one whose birth was refused for good",
             "self.birth = next.birth;", ""),
            ("a lost database has no other reader only where its register shows none",
             "beside_loss::has_other_reader(manifest.live_children, linked, manifest.has_pending_child_edit(), others)",
             "beside_loss::has_other_reader(manifest.live_children, linked, false, others)"),
            ("a lost database has no other reader only where its register shows none",
             "manifest.edges.keys().any(|child| *child != own)", "false"),
        ):
            self.check_rejected_replacements("lineage-register", law, original, (mutant,))
        for law, original, mutant in (
            ("a database closed to children takes no child and no fork edge", "closed: self.closed,", "closed: false,"),
            ("a database closed to children takes no child and no fork edge",
             "edge_write(lineage.unlinked, same, lineage.membership().opens())", "edge_write(lineage.unlinked, same, true)"),
            ("a database closed to children takes no child and no fork edge",
             "link_allowed(present, current.membership().admits(current.edges.contains_key(&edge_key(child))))", "link_allowed(present, true)"),
            ("a database closed to children takes no child and no fork edge", "let Some(next) = found.close().filter(|_| closed) else", "let Some(next) = found.close() else"),
            ("a disposal closes the database to children before it takes the erase ledger",
             " || !lineage::close_to_children(store, db_id).await?;", ";"),
        ):
            self.check_rejected_replacements("lineage-register", law, original, (mutant,))

    def test_a_key_is_leased_from_before_its_read_and_ended_in_both_regions(self):
        for law, original, mutant in (
            ("a filled slot reads the lease clock at its start and keeps the key only until that lease ends",
             "saturating_add(L_KEY);\n                Told::Done",
             "saturating_add(L_KEY * 2);\n                Told::Done"),
            ("a filled slot reads the lease clock at its start and keeps the key only until that lease ends",
             "self.slot.store(key.clone(), self.until)",
             "self.slot.store(key.clone(), self.slot.cache.now() + L_KEY)"),
            ("a filled slot reads the lease clock at its start and keeps the key only until that lease ends",
             "self.until = ends_by(self.until, opener);",
             "let _ = opener;"),
            ("a generation is made and destroyed in the buckets of both regions",
             "Region::Recovery => &self.replica,",
             "Region::Recovery => &self.primary,"),
            ("a generation is made and destroyed in the buckets of both regions",
             "What::Copy => Told::Bound(service.replica.bucket",
             "What::Copy => Told::Bound(service.primary.bucket"),
            ("a generation is made and destroyed in the buckets of both regions",
             "same: held.as_ref() == Some(&self.kept) }",
             "same: true }"),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))

    def test_a_keyring_counts_as_retired_changed_or_named_only_by_its_own_bytes(self):
        for shell, law, original, mutant in (
            ("page-successors", "a change counts as landed only by its own bytes",
             "Compared::Live(latest.payload() == expected, latest)", "Compared::Live(true, latest)"),
            ("page-successors", "a change counts as landed only by its own bytes",
             "Landed::Other(latest) => (Sent::Refused, Ok(ControlFlow::Continue(latest)))",
             "Landed::Other(_) => (Sent::Committed, Ok(ControlFlow::Break(KeyringCommit::InStep)))"),
            ("page-successors", "a change counts as landed only by its own bytes",
             "pending.finish(sent);", "pending.finish(Sent::Committed);"),
            ("page-successors", "retirement writes the permanent tombstone only over the exact revision that the inventory read or over its own empty copy",
             "            Held::Live(_) | Held::Absent => Err(failed(Error::Conflict)),",
             "            Held::Live(_) | Held::Absent => Ok(()),"),
            ("placed-erase-receipt", "the keyring update checks conflicting ownership and intact adoption on every base",
             "                    let mut bind = |keyring: &mut Keyring, ordinal: u16, name: &str| match keyring.bind(ordinal, name)? {\n                        Bind::Keep | Bind::Name => Ok(()),\n                        Bind::Gone => Err(keyhome::Error::Punctured),",
             "                    let mut bind = |keyring: &mut Keyring, ordinal: u16, name: &str| match keyring.bind(ordinal, name)? {\n                        Bind::Keep | Bind::Name | Bind::Gone => Ok(()),"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_the_waits_and_the_caches_share_the_key_watch(self):
        self.check_rejected_replacements(
            "keyring-lease", "serving and partner master caches use the selected lease and scheduling clocks",
            "Arc::new(bijection_effects::LeaseClock::new(effects.monotonic().clone())), effects.monotonic().clone()",
            ("Arc::new(bijection_effects::LeaseClock::new(effects.monotonic().clone())), rtdb_effects::system::monotonic()",),
            occurrences=2,
        )
        self.check_rejected_replacements(
            "keyring-lease", "cleanup wakes on the scheduler and evicts only by the safety clock",
            "(*until - now).min(KEY_WATCH)", ("*until - now",))

    def test_key_home_lease_and_puncture_use_the_lineage_keyring(self):
        for shell, law, original, mutants in (
            ("keyring-lease", "the cached lease keeps its original expiry",
             "self.leases.live_cached(&seal.ring()) {\n            return Ok(held.open(&self.clock, until));",
             ("self.leases.live_cached(&seal.ring()) {\n            return Ok(held.open(&self.clock, self.now() + L_KEY));",)),
            ("keyring-lease", "cached range authority requires an active ring and an unexpired clock",
             "self.active.strong_count() != 0 && runs(self.clock.now(), self.until)",
             ("runs(self.clock.now(), self.until)", "self.active.strong_count() != 0")),
            ("keyring-lease", "fresh lease starts before the key home read and rejects expiry",
             "if slot.store(held.clone(), until) {",
             ("if slot.store(held.clone(), self.now() + L_KEY) {", "if true {")),
            ("keyring-lease", "fresh lease starts before the key home read and rejects expiry",
             ("let until = ends_by(own, opener);\n"
              "            let held = HeldRing {"),
             ("let until = own;\n            let held = HeldRing {",)),
            ("keyring-lease", "a lease slot refuses to store a lease that has already expired",
             "if !runs(now, until) {",
             ("if !runs(until, now) {", "if false {")),
            ("keyring-lease", "renewal reads the key home past every lease",
             "self.home()?.read(seal.lineage, &keyring_name(seal.keyring)).await",
             ("Ok(Some(self.lease(object, seal).await?.0.as_ref().clone()))",)),
            ("frame-commitment", "page key derivation requires the covered leaf",
             "PageKey::derive(&self.cover.leaf(leaf)?, leaf)",
             ("PageKey::derive(&self.cover.leaf(Leaf { page: 0, ..leaf })?, leaf)",)),
            ("frame-commitment", "object puncture removes the subtree used to derive its page key",
             "rotation::puncture(self, Subtree::object(object)?)", ("Ok(())",)),
            ("frame-commitment", "record puncture evicts its lease under the slot lock before updating the home",
             "|keyring| keyring.puncture_object(u32::from(seal.object))",
             ("|_| Ok(())",)),
            ("frame-commitment", "record puncture evicts its lease under the slot lock before updating the home",
             "slot.clear();\n                rings.update_in_step(",
             ("rings.update_in_step(",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_family_head_mutants(self):
        for law, original, mutant in (
            ("the family head requires two distinct regional names",
             "serving.region().as_bytes(), recovery.region().as_bytes()", "serving.region().as_bytes(), serving.region().as_bytes()"),
            ("the header prefix commits the entire domain and founder", "bytes.extend_from_slice(domain);", ""),
            ("the header prefix commits the entire domain and founder", "bytes.extend_from_slice(family.founder.as_bytes());", ""),
            ("both header layouts encode the chosen revision and exact roots",
             "predecessor: previous.digest, operation, state_root", "predecessor: operation, operation, state_root"),
            ("bucket generation names separate the database space and the generation number",
             "digest.update(database.as_bytes());", ""),
            ("the same domain gates generation creation and destruction", "self.require_domain(expired.bucket())?;", ""),
            ("the same domain gates generation creation and destruction", "self.require_domain(bucket)?;", ""),
            ("destruction spends the expiry only after all three tombstones",
             "retirement.destroy_recovery_generation(bucket_space(generation.database), generation.number).await?;", ""),
            ("both regional preparations precede the witness advance and original-outcome recovery",
             "futures::try_join!(self.serving.prepare(header), self.recovery.prepare(header))?;",
             "self.serving.prepare(header).await?;"),
            ("a fresh family read begins with witness ReadIndex",
             "let head = self.witness.read_index(&self.family).await?",
             "let head = self.serving.current(&self.family).await?"),
            ("the header hashes the successor of its own predecessor",
             "header_revision(predecessor.map(|head| head.revision))", "header_revision(None)"),
            ("the header hashes the successor of its own predecessor",
             "header_bytes(&family, revision, predecessor, operation, state_root)", "header_bytes(&family, revision, None, operation, state_root)"),
            ("a regional header pairs its predecessor digest with the preceding revision",
             "header_layout(revision, expected.revision)", "header_layout(revision, revision)"),
            ("a regional header pairs its predecessor digest with the preceding revision",
             "HeadIdentity { revision: previous, digest: predecessor }", "HeadIdentity { revision, digest: predecessor }"),
            ("each regional open verifies the requested scope and identity",
             "if header.identity() != expected {", "if header.identity().revision != expected.revision {"),
            ("each regional open verifies the requested scope and identity",
             "bytes.strip_prefix(prefix.as_slice())", "bytes.strip_prefix(HEADER_PURPOSE)"),
            ("a retry behind the live tip recovers the original revision and compares the candidate",
             "self.witness.committed_at(&self.family, at).await?", "live.unwrap()"),
            ("a retry behind the live tip recovers the original revision and compares the candidate",
             "winner.revision, candidate.revision, winner == candidate", "candidate.revision, candidate.revision, winner == candidate"),
            ("a retry behind the live tip recovers the original revision and compares the candidate",
             "winner.revision, candidate.revision, winner == candidate", "winner.revision, candidate.revision, true"),
            ("regional custody settles only after the witness closes the original revision",
             "self.recovery.settle(&preparation)", "self.recovery.prepare(header)"),
            ("an open preparation epoch stays pending",
             "live == header.predecessor()", "live.is_some()"),
            ("an open preparation epoch stays pending",
             "JournalRead::Pending => return Ok(None)", "JournalRead::Pending => return Ok(Some(AdvanceOutcome::Committed(header.identity())))"),
            ("an open preparation epoch stays pending",
             "if header.family() != &self.family", "if false"),
            ("both regional preparations precede the witness advance and original-outcome recovery",
             "after_advance(response, self.outcome(header).await?)", "after_advance(response, None)"),
            ("recovery can only reopen the identical witnessed head",
             "open_checked(self.recovery.as_ref(), &self.family, head)", "open_checked(self.recovery.as_ref(), &self.family, other)"),
        ):
            self.check_rejected_replacements("family-head", law, original, (mutant,))

    def test_family_erase_seal_mutants(self):
        for law, original, mutant in (
            ("every retirement horizon is strictly behind the keeper witness and the committed floor never regresses",
             "self.declared_bound_micros, self.witnessed_lower.map(|time| time.0)", "Some(0), self.witnessed_lower.map(|time| time.0)"),
            ("every retirement horizon is strictly behind the keeper witness and the committed floor never regresses",
             "bound, mint, work, lower, self.previous_floor.map(|floor| floor.0)", "bound, mint, work, lower, None"),
            ("every retirement horizon is strictly behind the keeper witness and the committed floor never regresses",
             "retired_through: Timestamp(through)", "retired_through: Timestamp(lower)"),
            ("the joint gate blocks production seal construction",
             'Err(Anomaly::from_code(KEY_HOME, "Family erasure has not passed the activation gate"))',
             "Ok(Self(()))"),
            ("target and source preparation use the same quorum-selected header",
             "material.prepare_sources(&head, &group, &sources, standing.as_ref()).await?",
             "material.prepare_sources(&cached_head, &group, &sources, standing.as_ref()).await?"),
            ("a rebuilt group stands on its erase only where exactly that effect was applied",
             "state.applied(issuer, position.0, &effect)", "true"),
            ("a rebuilt group stands on its erase only where exactly that effect was applied",
             "header.operation() == operation", "true"),
            ("a rebuilt group stands on its erase only where exactly that effect was applied",
             "EraseBasis::Rebuilt(standing) => (Some(standing), None)", "EraseBasis::Rebuilt(_) => (None, None)"),
            ("a rebuilt group stands on its erase only where exactly that effect was applied",
             "EraseBasis::Pending(erase) => (None, erase)", "EraseBasis::Pending(_) => (None, None)"),
            ("a rebuilt group stands on its erase only where exactly that effect was applied",
             "target_suffices(sources.len(), owed.is_some())", "target_suffices(0, owed.is_some())"),
            ("the registration digest commits the full group and each source proof",
             "digest.update((group.units.len() as u64).to_be_bytes());", ""),
            ("the registration digest commits the full group and each source proof",
             "digest.update((sources.len() as u64).to_be_bytes());", ""),
            ("the registration digest commits the full group and each source proof",
             "digest.update(Sha256::digest(effect));", ""),
            ("an erase seal requires the original committed CAS outcome",
             "head.commit(&prepared.header).await.map_err(SealRefusal::AuthorityUnavailable)?",
             "AdvanceOutcome::Committed(prepared.header.identity())"),
            ("a family erase extends the issuer chain in the staged successor",
             "FamilyState::successor(&previous, closures, Vec::new())",
             "FamilyState::successor(&previous, Vec::new(), Vec::new())"),
            ("the registration digest commits the full group and each source proof",
             "digest.update(source.proof);", ""),
            ("the registration digest commits the full group and each source proof",
             "digest.update(group.admit_before.0.to_be_bytes());", ""),
            ("a fresh erase seal requires time and an exclusive cutoff beyond the retirement floor",
             "target.retired_through.map(|floor| floor.0), admit_before.0", "None, admit_before.0"),
            ("a fresh erase seal requires time and an exclusive cutoff beyond the retirement floor",
             "target.witnessed_lower.map(|time| time.0)", "Some(i64::MIN)"),
            ("a fresh erase seal requires time and an exclusive cutoff beyond the retirement floor",
             "matches!(target.closure, TargetClosure::Open)", "true"),
            ("a fresh erase seal requires time and an exclusive cutoff beyond the retirement floor",
             "Target::Closed => Err(SealRefusal::Closed)", "Target::Closed => Ok(())"),
        ):
            self.check_rejected_replacements("family-erase-seal", law, original, (mutant,))

    def test_replica_frozen_inventory_mutants(self):
        for law, original, mutant in (
            ('a replacement binding names the certified position and version of its source',
             "self.database_certificate_digest == database.certificate_digest, birth,",
             "true, birth,"),
            ('a replacement binding names the certified position and version of its source',
             "known: cut.manifest().names(self.replacement_database),",
             "known: false,"),
            ('a replacement binding names the certified position and version of its source',
             "database.is_taken_over_at(self.covered_position, self.covered_version)",
             "database.is_taken_over_at(self.covered_position, database.covered_version)"),
            ('a takeover compares both coordinates of the source cut',
             "SourceCut { position: self.covered_position, version: self.covered_version }",
             "SourceCut { position: self.covered_position, version: self.covered_position }"),
            ('an import installs only over the certified position and version of its source',
             "!certified.is_taken_over_at(intent.covered_position, intent.covered_version)",
             "!certified.is_taken_over_at(intent.covered_position, certified.covered_version)"),
            ("unknown shipment coverage cannot settle the replica surface",
             "if !journal.shipments_frozen(&head, erase).await? {\n            return Ok(Self::Pending);",
             "if !journal.shipments_frozen(&head, erase).await? {\n            return Ok(Self::Settled);"),
            ("the exact frozen bucket is required for every settlement record",
             "for region in [&family.serving, &family.recovery] {",
             "for region in [&family.serving] {"),
            ("recovery requires the surviving immutable registration before opening the base",
             "!= custody::registration(&body, &cut.certificate_locator)?",
             "== custody::registration(&body, &cut.certificate_locator)?"),
            ("only the settled loss and generation supply the exposure reader",
             "grant.fence.loss == fence.loss", "true"),
            ("the exact observed tip brackets exposure registration",
             "let after = self.family_tip(&cut.bucket).await?;", "let after = before;"),
            ("the exact observed tip brackets exposure registration",
             "still_current(after.as_ref()", "still_current(before.as_ref()"),
            ("both registered regional readbacks and the keeper tenure precede signing",
             "medium.read_registration(locator).await? != expected",
             "medium.read_registration(locator).await? == expected"),
            ("the exact frozen bucket is required for every settlement record",
             "if settlement.bucket != bucket {",
             "if settlement.bucket.database != bucket.database {"),
            ("the expired recovery buckets end beside the look at the databases",
             "first_failure(settled, ended)", "first_failure(ended, settled)"),
            ("the expired recovery buckets end beside the look at the databases",
             "let (settled, ended) = futures::join!(self.settle(&live, now), self.ledger.end_expired(&live, now));",
             "let settled = self.settle(&live, now).await;\n        let ended = self.ledger.end_expired(&live, now).await;"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_bucket_signed_floor_mutants(self):
        for law, original, mutant in (
            ("live bucket admission preserves the inclusive signed restore floor",
             "if rtdb_domain::cut_selection::cut_retired(self.live.restorable_floor.0, at.0) {",
             "if rtdb_domain::cut_selection::cut_retired(at.0, self.live.restorable_floor.0) {"),
            ("live bucket admission preserves the inclusive signed restore floor",
             "if rtdb_domain::cut_selection::cut_retired(self.live.restorable_floor.0, at.0) {",
             "if at <= self.live.restorable_floor {"),
            ("both registered regional readbacks and the keeper tenure precede signing",
             "let (stored, put) = recovery_step::after_create(put, read)?;",
             "let (stored, put) = recovery_step::after_create(Ok(()), read)?;"),
            ("the first region's authenticated certificate bytes decide the partner copy and coverage digest",
             "let (stored, _) = recovery_step::after_create(put, read)?;",
             "let (stored, _) = recovery_step::after_create(Ok(()), read)?;"),
            ("certificate publication checks the signed floor before both regional writes",
             "live.check_cut(bucket, at)?;\n        let sealed = seal_object(",
             "live.check(bucket)?;\n        let sealed = seal_object("),
            ("both registered regional readbacks and the keeper tenure precede signing",
             "live.check_cut(bucket, at)?;\n    let sealed = seal_object(",
             "live.check(bucket)?;\n    let sealed = seal_object("),
            ("certificate publication checks eligibility again after the exact partner readback",
             "ship_regional(active, self.entropy, custody, authority, destination, at, &signed).await?;\n        authority.eligible_bucket(bucket).await?.check_cut(bucket, at)?;",
             "ship_regional(active, self.entropy, custody, authority, destination, at, &signed).await?;\n        "),
            ("the first region's authenticated certificate bytes decide the partner copy and coverage digest",
             "cut: certified_cut(&self.body, &self.locator, &signed), certified: self.body.certified,",
             "cut: certified_cut(&self.body, &self.locator, &stored), certified: self.body.certified,"),
            ("a returned cut is admitted only as the cut that each region's certificate certifies",
             "if certified_cut(&body, &cut.certificate_locator, &signed) != *cut {",
             "if body.through != cut.covered_position {"),
            ("a cut says of its image what the certificate says of the open erases and of the held rows",
             "open_erase: body.open_erase,", "open_erase: None,"),
            ("a cut says of its image what the certificate says of the open erases and of the held rows",
             "held_rows: body.held_rows,", "held_rows: HeldRows::None,"),
            ("an image that no import accepts is never kept for a later pass",
             "    if cut.open_erase.is_some() { return Ok(None); }\n", ""),
            ("coverage checks the original five fields against the independent cut",
             "census: wire.census_micros,", "census: wire.witnessed_micros,"),
            ("coverage checks the original five fields against the independent cut",
             "stated, &cut.digest(), &expected.certificate_digest,", "stated, &cut.digest(), &cut.digest(),"),
            ("coverage checks the original five fields against the independent cut",
             "expected.covered_position, expected.covered_version,", "expected.covered_position, wire.covered_version,"),
            ("coverage issues the verified fields with the independent witness time",
             "covered_position: form.position,", "covered_position: form.version,"),
            ("coverage issues the verified fields with the independent witness time",
             "manifest_digest: bytes(form.manifest),", "manifest_digest: bytes(form.certificate),"),
            ("no caller is told of a coverage, and none proves one, while an open erase keeps the image from an import",
             "let entry = recoverable(cut, database)?;", "let entry = cut.database(database)?;"),
            ("no caller is told of a coverage, and none proves one, while an open erase keeps the image from an import",
             "let expected = recoverable(cut, database)?;", "let expected = cut.database(database)?;"),
            ("an image is kept only in the width of its bucket and under the family head that it names",
             "if bucket.check(window, time).is_err() {\n        return Ok(None);\n    }",
             "let _ = (window, time);"),
            ("an image is kept only in the width of its bucket and under the family head that it names",
             "tip.as_ref().map(|head| (head.revision, head.digest.as_slice())),",
             "tip.as_ref().map(|head| (head.revision, certified.digest.as_slice())),"),
            ("a parked image is reused only under the family head that it names",
             "let unmoved = FamilyWitnessRead::read_index(self, &family).await? == Some(certified);",
             "let unmoved = FamilyWitnessRead::read_index(self, &family).await?.is_some();"),
            ("restore opens the live bucket before reading any regional bytes",
             "live.check_cut(bucket, at)?;\n    drop(live);",
             "live.check(bucket)?;\n    drop(live);"),
            ("certificate reads drop the checked image and recheck live bucket and family authorities before returning evidence",
             "current.check_cut(bucket, Version(cut.covered_version))?;",
             "current.check_cut(bucket, Version(cut.covered_position))?;"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_failover_observation_mutants(self):
        for law, original, mutant in (
            ("a failover observation signs the covered versions of eligible live cuts in manifest order",
             "entry.covered_version, entry.open_erase", "entry.covered_position, entry.open_erase"),
            ("a failover observation signs the covered versions of eligible live cuts in manifest order",
             "entry.covered_version, entry.open_erase", "entry.covered_version, None"),
            ("the observation binds the ordered cell names, challenge and manifest before each database and big-endian version",
             ".str(source).str(replacement)", ".str(replacement).str(source)"),
            ("the observation binds the ordered cell names, challenge and manifest before each database and big-endian version",
             ".bytes(challenge).bytes(manifest)", ".bytes(manifest)"),
            ("the observation binds the ordered cell names, challenge and manifest before each database and big-endian version",
             "hash.update(version.to_be_bytes());", "hash.update(version.to_le_bytes());"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_checked_recovery_image_mutants(self):
        for law, original, mutant in (
            ("both registered regional readbacks and the keeper tenure precede signing",
             "drop(check_recovery_image(&body, &chain, opened, builder, authority).await?);", "drop(opened);"),
            ("both registered regional readbacks and the keeper tenure precede signing",
             "is_ok_and(|opened| opened.as_slice() == plain)", "is_ok()"),
            ("the signed position closes the suffix advanced from the base in inventory order",
             "let mut through = self.base.last;", "let mut through = self.through;"),
            ("the signed position closes the suffix advanced from the base in inventory order",
             "advance_extent(through, extent.first, extent.last)", "advance_extent(through, extent.first, extent.first)"),
            ("the signed position closes the suffix advanced from the base in inventory order",
             "suffix_reaches_cut(through, self.through)", "suffix_reaches_cut(through, through)"),
            ("checked log position and database identity precede issuer replay",
             "same_basis, physical.0, self.through,", "same_basis, self.through, self.through,"),
            ("checked log position and database identity precede issuer replay",
             "logical.basis.is_at(*self.bucket.database.as_bytes(), self.through_version)",
             "logical.basis.version().0 == self.through_version"),
            ("checked log position and database identity precede issuer replay",
             "logical.system_time.0, self.through_time.0,", "logical.system_time.0, logical.system_time.0,"),
            ("checked image admission verifies every committed issuer state and later retirement",
             "for header in chain {", "for header in chain.iter().skip(1) {"),
            ("closure replay starts at each issuer's first closure, since an image claims no mark",
             "let mut marks = BTreeMap::new();\n    for header in chain {", "let mut marks = claimed;\n    for header in chain {"),
            ("an image with an erase that its family head does not hold bears no replacement",
             "require_sealed_erase(image, erase)?;", "require_sealed_erase(image, erase).ok();"),
            ("a replacement writes its files under every closure its birth owes",
             ".admit_lineage_erasures(&masks);", ";"),
            ("a replacement writes its files under every closure its birth owes",
             "owed,", "owed: Vec::new(),"),
            ("an image ships every cold manifest its roots and suffix records name, with the objects of its runs",
             "manifests.extend(head.archived_manifests()", "drop(head.archived_manifests()"),
            ("an image ships every cold manifest its roots and suffix records name, with the objects of its runs",
             "if let Some(summary) = record.installed_manifest() {", "if let Some(summary) = None::<&rtdb_catalog::ColdManifestSummary> {"),
            ("every shipped image object draws its own salt, and an object without one does not open",
             "extent.encode(&ImageSalt::draw(entropy)?)?", "extent.encode(&salt)?"),
            ("every shipped image object draws its own salt, and an object without one does not open",
             "(input.str()? == SUFFIX_DOMAIN).then_some(())?;\n        ImageSalt::skip(input)?;", "(input.str()? == SUFFIX_DOMAIN).then_some(())?;\n        let _: [u8; 32] = fixed(input)?;"),
            ("every shipped image object draws its own salt, and an object without one does not open",
             "(salt != [0; 32]).then_some(Self(salt))", "Some(Self(salt))"),
            ("the fence of a lost cell never says that a loss which it sent or found recorded was not applied",
             "behind_what_stands(sent, current.select_fence(loss))?;",
             "current.select_fence(loss)?;"),
            ("the fence of a lost cell never says that a loss which it sent or found recorded was not applied",
             "return behind_what_stands(true, Err(writer_fenced()));",
             "return Err(writer_fenced());"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_every_tagged_object_is_opened_behind_its_tag(self):
        for law, original, mutant in (
            ("a witness fence is decoded only behind its tag",
             'rtdb_storage_encoding::format_tag::body(WITNESS_FENCE, bytes)', 'bytes.get(WITNESS_FENCE.len()..)'),
            ("an object admission is decoded only behind its tag",
             'rtdb_storage_encoding::format_tag::body(ADMISSION_REGISTER, &bytes)', 'bytes.get(ADMISSION_REGISTER.len()..)'),
            ("an erase entry is decoded only behind its tag",
             'rtdb_storage_encoding::cbor_record::decode(tagged(ENTRY, bytes)?)', 'rtdb_storage_encoding::cbor_record::decode(&bytes[ENTRY.len()..])'),
            ("a page of erased subjects is decoded only behind its tag",
             'rtdb_storage_encoding::cbor_record::decode(tagged(PAGE, bytes)?)', 'rtdb_storage_encoding::cbor_record::decode(&bytes[PAGE.len()..])'),
            ("a page of closed units is decoded only behind its tag",
             'format_tag::body(PAGE, &bytes).map(', 'Some(&bytes[PAGE.len()..]).map('),
            ("a filter of closed units is decoded only behind its tag",
             'format_tag::body(FILTER, &bytes).and_then(', 'Some(&bytes[FILTER.len()..]).and_then('),
            ("an erase retirement is read only under the format version of its family",
             'store.register_family::<Retirement>(RECORD).read(&key)', 'store.register_family::<Retirement>(HEAD).read(&key)'),
            ("the head of the erase retirements is read only under the format version of its family",
             'store.register_family::<Head>(HEAD).read(key)', 'store.register_family::<Head>(RECORD).read(key)'),
            ("a progress record is decoded only behind its tag",
             'rtdb_storage_encoding::format_tag::body(PROGRESS, bytes)', 'bytes.get(PROGRESS.len()..)'),
            ("a metadata patch is decoded only behind its tag",
             'rtdb_storage_encoding::format_tag::body(METADATA_PATCH, bytes)', 'bytes.get(METADATA_PATCH.len()..)'),
            ("a restore version is read only behind its tag",
             'format_tag::body(RESTORE_VERSION, &pointer)', 'pointer.get(RESTORE_VERSION.len()..)'),
            ("staged payload custody checks its version before it reads a field",
             '#[codec(tag = 3)]\n', ''),
            ("an upload token hands out its handle only behind the tag of the leaf",
             'format_tag::body(format, &self.opaque)', 'self.opaque.get(format.len()..)'),
            ("a scan fragment is decoded only behind its tag",
             'format_tag::body(FRAGMENT, bytes)', 'bytes.get(FRAGMENT.len()..)'),
        ):
            self.check_rejected_replacements("format-tags", law, original, (mutant,))

    def test_format_delete_unit_custody(self):
        for law, original, mutant in (
            ("the positioned event digest includes the exact delete units when present",
             'entity_key, document, units)).map_err(invalid)?', 'entity_key, document)).map_err(invalid)?'),
            ("redaction and masking both revoke the stored evidence",
             'self.op = EventOp::Redacted;\n        self.retains_admission = false;', 'self.op = EventOp::Redacted;'),
            ("the page hides masked keys and passes operation, retention and validity to the delete unit gate",
             'self.op == EventOp::Delete, self.retains_admission, units.is_valid(self.row)', 'self.op == EventOp::Delete, true, units.is_valid(self.row)'),
            ("the batch writes delete units beside the documents only for permitted operations",
             'let mut builder = BinaryBuilder::with_capacity(events.len(), bytes);\n    for event in events { builder.append_option(event.delete_units()); }',
             'let mut builder = BinaryBuilder::with_capacity(events.len(), bytes);\n    for event in events { builder.append_option(None); }'),
            ("a funded batch writes delete units only after each is checked against its operation",
             'delete_units_bytes);\n            for event in events { builder.append_option(event.delete_units()); }',
             'delete_units_bytes);\n            for _ in events { builder.append_option(None::<&[u8]>); }'),
            ("a funded batch writes delete units only after each is checked against its operation",
             '-> Result<usize> {\n    events.iter().try_fold(0usize, |total, event| {\n'
             '        let Some(units) = event.delete_units() else { return Ok(total) };\n'
             '        if !page_rules::may_name_units(op_leg(event.header().op)) {',
             '-> Result<usize> {\n    events.iter().try_fold(0usize, |total, event| {\n'
             '        let Some(units) = event.delete_units() else { return Ok(total) };\n'
             '        if false {'),
            ("a funded batch writes delete units only after each is checked against its operation",
             'batch.append_evidence(events, delete_units_bytes, has_retry_horizons, memory)?;',
             'batch.append_evidence(events, 0, has_retry_horizons, memory)?;'),
            ("the reader validates every present unit list against its operation and encoding",
             'view.validate_delete_units()?;', ''),
            ("the stored delete units field selects the units role",
             'if name == DELETE_UNITS_FIELD { return EventColumn::Units; }', 'if name == DELETE_UNITS_FIELD { return EventColumn::Other; }'),
            ("internal event projection carries delete units and the retry horizon",
             'EventColumn::Units | EventColumn::RetryHorizon => Step::Keep', 'EventColumn::Units | EventColumn::RetryHorizon => Step::Skip'),
            ("compaction carries the delete units column if any input has it",
             'inputs.iter().any(|input| input.data.reader.schema().index_of(field).is_ok())',
             'inputs.iter().all(|input| input.data.reader.schema().index_of(field).is_ok())'),
            ("compaction carries the delete units column if any input has it",
             'redacted_leg, include_units,', 'redacted_leg, include_units: false,'),
        ):
            self.check_rejected_replacements("authz-event-custody", law, original, (mutant,))

    def test_catalog_names_and_stored_sketches(self):
        for law, original, mutant in (
            ("catalog relation names keep stable UTF16 code unit order",
             "a.encode_utf16().cmp(b.encode_utf16())", "a.cmp(b)"),
            ("catalog relation names keep stable UTF16 code unit order",
             "names.sort_by(", "names.sort_unstable_by("),
            ("catalog sketch merges hand both byte slices to the register union and preserve the damage kind",
             "registers::union_of(left, right)", "registers::union_of(left, left)"),
            ("catalog sketch merges hand both byte slices to the register union and preserve the damage kind",
             "registers::union_of(left, right).map_err(|why| Anomaly::from_code(rtdb_value::errors::CORRUPT_HLL, why.reason()))",
             "registers::union_of(left, right).map_err(|why| Anomaly::from_code(rtdb_value::errors::ALLOCATION_FAILED, why.reason()))"),
        ):
            self.check_rejected_replacements("format-tags", law, original, (mutant,))

    def test_fsst_dictionary_tags_and_offsets(self):
        for law, original, mutant in (
            ("FSST emits each resolved token from the local dictionary and advances by its exact tail",
             "stream::resolve(encoded, &self.symbols)?", "stream::resolve(encoded, &[])?"),
            ("FSST emits each resolved token from the local dictionary and advances by its exact tail",
             "emit(piece);", "emit(rest);"),
            ("FSST settlement uses both capacities and native offset width",
             "self.offsets.capacity()", "self.offsets.len()"),
            ("FSST training spends a single sample budget on overlapping candidates",
             "fsst_step::unspent(budget, sample.len())", "fsst_step::SAMPLE"),
            ("FSST reserves the escape tag and registers every ranked symbol",
             "take(ESC as usize)", "take(256)"),
            ("FSST reserves the escape tag and registers every ranked symbol",
             "b.cmp(a)", "a.cmp(b)"),
            ("FSST marks both ends of each row under one dictionary",
             "table.append(row.as_ref(), &mut data);", "table.append(&[], &mut data);"),
        ):
            self.check_rejected_replacements("format-tags", law, original, (mutant,))

    def test_decimal_schema_relocation_mutants(self):
        for law, original, mutant in (
            ("the wire schema removes both annotations only after recording each decimal",
             "metadata.remove(INTERNAL_DECIMAL_SCALE_KEY);", ""),
            ("the copied schema rebases the original little endian root after applying replacements",
             "u32::try_from(schema.table().loc())", "u32::try_from(0)"),
            ("the native schema consumes exactly the visited decimal parameters",
             "with_decimal_parameters(field, decimals.next()", "with_decimal_parameters(field, decimals.next_back()"),
        ):
            self.check_rejected_replacements("arrow-buffer-layout", law, original, (mutant,))

    def test_projected_event_layout_mutants(self):
        for law, original, mutant in (
            ("the put schema and selection follow the same identity and name choices",
             'event_field(child.name(), columns)', 'event_field(child.name(), &[])'),
            ("the put schema and selection follow the same identity and name choices",
             'leaves_out(children.len(), retained.len())', 'leaves_out(children.len(), children.len())'),
            ("the projection sees both root and nested omissions",
             'is_asked_for(source.fields().len(), fields.len(), nested)', 'is_asked_for(source.fields().len(), fields.len(), false)'),
            ("the repeated output schema and positions use the same requested order",
             'schema.project(&output)', 'schema.project(columns)'),
            ("the full decoder keeps repeated positions and the original row count",
             'places_within(positions, &columns)', 'places_within(&[0], &columns)'),
            ("partial event operations need the decoded union",
             'array.as_any().downcast_ref::<UnionArray>()', 'None'),
            ("partial put documents need the decoded struct",
             'child.as_any().downcast_ref::<StructArray>()', 'None'),
            ("the prepared reader takes the kept positions at the source width",
             'source_positions(&self.indices, source.fields().len())', 'source_positions(&self.indices, self.indices.len())'),
            ("the rebuilt dense union preserves source tags and offsets",
             'source.offsets().cloned()', 'None'),
        ):
            self.check_rejected_replacements("arrow-buffer-layout", law, original, (mutant,))

    def test_arrow_buffer_layout_mutants(self):
        for law, original, mutant in (
            ("a buffer is cut from its body only at the judged place, and decodes to the judged length",
             'placed(buffer.offset(), buffer.length(), body_length)',
             'placed(buffer.offset(), buffer.length(), usize::MAX)'),
            ("a buffer is cut from its body only at the judged place, and decodes to the judged length",
             'let stated = compressed_length(span.start)',
             'let stated = compressed_length(0)'),
            ("an LZ4 frame is read block by block, and holds exactly the stated bytes",
             'decoded_after(decoded, block, expected)',
             'decoded_after(decoded, block, usize::MAX)'),
            ("an LZ4 frame is read block by block, and holds exactly the stated bytes",
             '    if decoded != expected { return Err(Lz4FrameError::Short); }\n',
             ''),
            ("a message is admitted only after each buffer that a codec makes was read to its stated length",
             'if decompresses { validate_lz4_frame(within(body, span.start + 8..span.end)?, expected)?; }',
             'let _ = (span, expected, decompresses);'),
            ("a Flight message is admitted only after each buffer that a codec makes was read to its stated length",
             'if !decompresses { continue; }',
             'if span.start > 0 { continue; }'),
            ("a COPY file is charged for the judged layout of each buffer, read from its own place",
             'reader.seek(SeekFrom::Start(body + start as u64))?;',
             'reader.seek(SeekFrom::Start(body))?;'),
        ):
            self.check_rejected_replacements("arrow-buffer-layout", law, original, (mutant,))

    def test_child_place_mutants(self):
        for law, original, mutant in (
            ("a new column summary is named by its place in the file",
             'file_place(output.len(), base)',
             'file_place(output.len(), 0)'),
            ("every child place of a leaf that moves is moved by one distance",
             'moved_child(index, distance)',
             'moved_child(index, 0)'),
            ("every child place of a leaf that moves is moved by one distance",
             'indices.values().iter().copied().map(shift).collect',
             'indices.values().iter().copied().map(Ok).collect'),
            ("a leaf from another file has its children counted from its place in this one",
             'element_place::leaf_distance(base, place)',
             'element_place::leaf_distance(0, place)'),
            ("a leaf from another file has its children counted from its place in this one",
             'let array = placed_children(array, columns.base(), ends.last())?;',
             'let array = placed_children(array, columns.base(), 0)?;'),
        ):
            self.check_rejected_replacements("child-places", law, original, (mutant,))

    def test_directory_section_mutants(self):
        for law, original, mutant in (
            ("audit and map entries each cover the written digests",
             'entries_cover_pages(audit.pages.len(), self.digests.len())',
             'entries_cover_pages(audit.pages.len(), audit.pages.len())'),
            ("audit and map entries each cover the written digests",
             'entries_cover_pages(zms.maps.pages.len(), self.digests.len())',
             'entries_cover_pages(zms.maps.pages.len(), zms.maps.pages.len())'),
            ("the reservation counts the flag byte for the same maps",
             'section_flags(bytes, self.zone_maps.is_some())', 'section_flags(bytes, self.audit.is_some())'),
            ("a page directory is written with the byte of its own sections, and only in the third format",
             'self.encode_sections(bytes)', 'Ok(())'),
            ("a page directory is written with the byte of its own sections, and only in the third format",
             'if let Some(flags) = encoded_flags(sections) { bytes.push(flags); }',
             'bytes.push(0);'),
            ("a page directory is written with the byte of its own sections, and only in the third format",
             'Sections { audit: self.audit.is_some(), zone_maps: self.zone_maps.is_some() }',
             'Sections { audit: false, zone_maps: self.zone_maps.is_some() }'),
            ("a page directory is read in the format of its first bytes, with one digest for each page of its footer",
             'read_parts(&mut rest, head.format, decoder.page_count())',
             'read_parts(&mut rest, Format::V2, decoder.page_count())'),
            ("each stated section is read with one entry for each page, and nothing may follow the last one",
             'PageZoneMap::decode_all(&mut entries, decoder.page_count())',
             'PageZoneMap::decode_all(&mut entries, 0)'),
            ("each stated section is read with one entry for each page, and nothing may follow the last one",
             '        if !rest.is_empty() {\n            return Err(damaged("Trailing bytes in page directory"));\n        }\n',
             ''),
        ):
            self.check_rejected_replacements("directory-sections", law, original, (mutant,))

    def test_a_timestamp_directory_delimits_each_page(self):
        for law, original, mutant in (
            ("the timestamp directory records every nonempty chunk and its actual order",
             "timestamps.chunks(ROWS)", "timestamps.chunks(ROWS - 1)"),
            ("the timestamp directory records every nonempty chunk and its actual order",
             "timestamps.is_sorted(), &entries", "true, &entries"),
            ("each timestamp page starts at the consumed byte count and follows the preceding maximum",
             "entry.stands(n, (length - input.len()) as u64, ordered, last)", "entry.stands(n, entry.offset, ordered, last)"),
            ("each timestamp page starts at the consumed byte count and follows the preceding maximum",
             "last = Some(entry.max);", "last = Some(entry.first);"),
            ("timestamp scans retain exactly the requested rows and check the remaining extent",
             "directory::covers_extent(input.len(), outer, count, initial, last)", "directory::covers_extent(0, outer, count, initial, last)"),
        ):
            self.check_rejected_replacements("directory-sections", law, original, (mutant,))

    def test_a_column_keeps_its_layout_its_rows_and_its_id(self):
        for law, original, mutant in (
            ("float sizing charges the actual list or the fixed padding",
             "step::summed(count, step::list_slots(holds, fixed))", "step::summed(count, step::list_slots(holds, None))"),
            ("float emission visits the same slot count and index",
             "view.typed_float(index).ok_or_else(layout_error)", "view.typed_float(0).ok_or_else(layout_error)"),
            ("float packing spends its own reservation before appending components",
             "charge_step::packed_floats(count, values.len(), field.size(), dense)", "charge_step::packed_floats(count, values.len(), field.size(), false)"),
            ("variable float offsets never spend fixed padding",
             "step::list_slots(value.list_view().map(|view| view.len()), None)", "step::list_slots(value.list_view().map(|view| view.len()), Some(1))"),
            ("every owned component must open and every numeric leg must be a float or null",
             "(0..values.len()).all(|index|", "(0..values.len()).any(|index|"),
            ("every owned component must open and every numeric leg must be a float or null",
             "list.element_type().legs().iter().all(|leg|", "list.element_type().legs().iter().any(|leg|"),
            ("float padding uses the first leg only in the absence of a null tag",
             "float_null(id(&DataType::Null), padding_id == f32_id)", "float_null(None, padding_id == f32_id)"),
            ("a float row emits its own tag and advances only that leg",
             "places.place(tag as usize)", "places.place(padding_id as usize)"),
            ("the null child is as long as the rows assigned to its tag",
             "places.leg_rows(id as usize)", "places.leg_rows(0)"),
            ("a padded float advances its matching builder",
             "f64s.append_null();", "f32s.append_null();"),
            ("the frame feeds every supplied part to one digest in order",
             "for part in parts { digest.update(part); }", "for part in parts.into_iter().skip(1) { digest.update(part); }"),
            ("the execution leaf decodes each unsigned scalar at its original width",
             "Value::I32(raw_cell_step::signed_word(*raw))", "Value::I64(raw_cell_step::signed_long(*raw as u64))"),
            ("map admission visits each key and each value and delegates scalar leaves",
             "admit_execution_value(key)?; admit_execution_value(value)?;", "admit_execution_value(value)?;"),
            ("the execution layout uses the scalar table and keeps unchanged types",
             "Some(signed) => T::Scalar(signed)", "Some(signed) => physical.clone()"),
            ("execution joins union legs only after each leg opens",
             "legs.iter().map(execution_type)", "legs.iter().cloned()"),
            ("the hash walk requests both map fields and only the rows of each sliced run",
             "Self::Entry(..) => 2,", "Self::Entry(..) => 1,"),
            ("the hash walk requests both map fields and only the rows of each sliced run",
             "family(self, rows.start, rows.end)", "family(self, 0, rows.end)"),
            ("a decoded map pair lends its key and value in the positions requested by entry_part",
             "EntryPart::Key => key.as_ref(),", "EntryPart::Key => value.as_ref(),"),
            ("a sliced run reads the absolute request in both plain and nested layouts",
             "None => Hashed::cell(field, *array, at),", "None => Hashed::cell(field, *array, 0),"),
            ("a decoded map contributes one member for every entry",
             "Value::Map { entries, .. } => entries.len(),", "Value::Map { entries, .. } => 0,"),
            ("each normalized leg reports both name agreement and whether nulls share a value leg",
             "record_leg(plan, same, plain == &LogicalType::Null, logical.nullable())",
             "record_leg(plan, None, plain == &LogicalType::Null, logical.nullable())"),
            ("only a joined union can retain its original positions and conflicts require execution checks",
             "union_action(plan, matches!(logical, LogicalType::Union(_)), changed)", "union_action(plan, true, changed)"),
            ("replacing children preserves both type ids and offsets",
             "fields, union.type_ids().clone(), union.offsets().cloned(), children",
             "fields, union.type_ids().clone(), None, children"),
            ("a null uses a nullable singleton or its explicit leg while live targets match by name",
             "target_slot(targets.len(), target.is_nullable(),", "target_slot(targets.len(), true,"),
            ("a normalized row reads its own offset or the synthetic child after all sources",
             "array.is_null(offset), source, target, offset,", "array.is_null(0), source, target, offset,"),
            ("a normalized row reads its own offset or the synthetic child after all sources",
             "sources.len(), null_target,", "0, null_target,"),
            ("a normalized row reads its own offset or the synthetic child after all sources",
             "picks.push(target as i8, pick)", "picks.push(target as i8, (source, offset))"),
            ("only a first pick loads its source and every pick gets that source's slot",
             "child_slot(&mut positions[*source], arrays.len())", "child_slot(&mut positions[0], arrays.len())"),
            ("only a first pick loads its source and every pick gets that source's slot",
             "aligned_child(sources.get(*source), target,", "aligned_child(sources.first(), target,"),
            ("a relaid child is funded and must match its requested physical type",
             "if physical.data_type() != target.data_type()", "if physical.data_type() != field.data_type()"),
            ("lending requires a sole source and the actual number of relayouts",
             "identity_child(picks, array.len(), reservations.len())", "identity_child(picks, array.len(), 0)"),
            ("a funded union takes the first admitting leg of the current value and pads only undefined children",
             "writing_leg(matches!(value, Value::Undefined), admissions.len(),",
             "writing_leg(matches!(value, Value::Null), admissions.len(),"),
            ("a funded union takes the first admitting leg of the current value and pads only undefined children",
             "admissions.get(at).is_some_and(|leg| leg.accepts(value))",
             "admissions.first().is_some_and(|leg| leg.accepts(value))"),
            ("the funded union appends the chosen leg's own offset and value",
             "(ids.get(leg), children.get_mut(leg))",
             "(ids.get(leg), children.get_mut(0))"),
            ("the funded union appends the chosen leg's own offset and value",
             "union_builder.append_dense(id, offset)?;",
             "union_builder.append_dense(id, 0)?;"),
            ("a gathered cell names its own source and row, and is refused outside of it",
             "if !columns_step::source_row(row, array.len()) || (!logical",
             "if (!logical"),
            ("a gathered cell names its own source and row, and is refused outside of it",
             "columns_step::source_row(row, array.len())", "columns_step::source_row(0, array.len())"),
            ("a gathered cell names its own source and row, and is refused outside of it",
             "let unread = !whole && source.own_type && ",
             "let unread = !whole && "),
            ("a source that is laid out again is named by the place in its own selection",
             "source.picks.push((0, row));\n                    position",
             "source.picks.push((0, row));\n                    row"),
            ("a gathered column without nulls has none",
             "&& array.logical_null_count() != 0 {",
             "&& array.null_count() != 0 {"),
            ("a gathered column without nulls has none",
             "if !columns_step::takes_absent(logical.nullable(), *logical == LogicalType::Nothing)",
             "if !columns_step::takes_absent(true, *logical == LogicalType::Nothing)"),
            ("only a whole compact aligned column is lent",
             "columns_step::covers_column(source.picks.len(), cells.len())",
             "columns_step::covers_column(source.picks.len(), source.picks.len())"),
            ("the gathered map inspects logical nulls of its keys",
             "columns_step::complete_keys(entries.column(0).logical_null_count())",
             "columns_step::complete_keys(entries.column(1).logical_null_count())"),
            ("a number is copied from the row that the event names, and a null as a null",
             "Some(PutColumn::Stored(_, array, row)) if array.is_valid(row) => {",
             "Some(PutColumn::Stored(_, array, row)) => {"),
            ("a cell is copied plainly only between equal types",
             "&& field.data_type() == target.data_type() && array.data_type() == target.data_type()",
             "&& array.data_type() == target.data_type()"),
            ("a run ends where its cell differs from the one before it",
             "        previous = Some(cell);\n",
             "        previous = previous.or(Some(cell));\n"),
            ("cells of two types, and lists of two lengths, are never one run",
             "if !compatible_kind(a, b) { return false; }",
             ""),
            ("floats are one run only with equal bits",
             "left.as_primitive::<Float64Type>().value(i).to_bits() == right.as_primitive::<Float64Type>().value(j).to_bits()",
             "left.as_primitive::<Float64Type>().value(i) == right.as_primitive::<Float64Type>().value(j)"),
            ("a slice of a union moves each row by the start of its own leg",
             "*starts.get(tag as usize)?, 0)",
             "0, 0)"),
            ("a union is copied as it lies only where each leg is whole",
             "starts.iter().all(|&start| start == 0) && fields",
             "fields"),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("column-layouts", law, original, (mutant,))

    def test_no_writer_copies_a_slot_as_it_lies(self):
        for law, original, mutant in (
            ("a Parquet file takes only the rows of a page",
             "let (batch, charges) = rtdb_columnar::rows_only_paid(batch, memory)?;",
             "let (batch, charges) = (Cow::Borrowed(batch), Vec::new());"),
            ("the copy for a Parquet page is paid from its budget",
             "let (physical, _charges) = self.plan.encode_batch(page, memory)?;",
             "let (physical, _) = self.plan.encode_batch(page, memory)?;"),
            ("files, streams and patched pages take only the rows of a page",
             "let (page, charges) = rtdb_columnar::rows_only_paid(page, memory)?;",
             "let charges = Vec::new();"),
            ("Arrow streams, COPY out and Flight take only the rows of a page",
             "let (clear, charges) = rtdb_columnar::rows_only_paid(batch, memory)?;",
             "let (clear, charges) = (Cow::Borrowed(batch), Vec::new());"),
            ("a validity tail is excused only when every selected row is set",
             "bits.inner().count_set_bits_offset(offset, len)", "bits.inner().count_set_bits_offset(0, len)"),
            ("a validity tail is excused only when every selected row is set",
             "step::exact_tail(mismatch, len)", "step::exact_tail(None, len)"),
            ("the exact record takes the selected bitmap, children and offset widths",
             "SpanWalk::List64 => exact_span_list::<i64>(data, start, len)", "SpanWalk::List64 => exact_span_list::<i32>(data, start, len)"),
            ("the exact record takes the selected bitmap, children and offset widths",
             "exact_span_values(data, start, len, offset, walk)", "exact_span_values(data, start, len, start, walk)"),
            ("both list widths require the checked child interval and the first child",
             "exact_span_layout(child, first, rows)", "exact_span_layout(child, 0, rows)"),
            ("both list widths require the checked child interval and the first child",
             "moved_offset(last.as_usize(), first, 0)", "moved_offset(last.as_usize(), 0, 0)"),
            ("the concatenation walk applies the same admission to every child",
             "fields.iter().all(|field| supported(field.data_type()))", "fields.iter().any(|field| supported(field.data_type()))"),
            ("an omitted span bitmap represents zero nulls and every other bitmap concatenates the source marks",
             "None => validity.append_n(source.len(), true)", "None => validity.append_n(source.len(), false)"),
            ("the span plan charges every page after checking layout and schema",
             "step::page_descriptors(pages.len(), first.num_columns())", "step::page_descriptors(1, first.num_columns())"),
            ("the span plan charges every page after checking layout and schema",
             "if !shared_layout(first, pages, exact)", "if !shared_layout(first, pages, true)"),
            ("schema agreement is unconditional and only exact records skip concatenation admission",
             "pages.iter().all(|page| page.schema_ref() == first.schema_ref())", "pages.iter().any(|page| page.schema_ref() == first.schema_ref())"),
            ("the span column pays for each source and both bitmaps before appending nodes",
             "step::column_allocation(sources.len(), rows, data_type == &DataType::Boolean)", "step::column_allocation(sources.len(), rows, false)"),
            ("fixed lists and fixed buffers take the same checked slice coordinates",
             "Ok(buffer.slice_with_length(start, length))", "Ok(buffer.slice_with_length(0, length))"),
            ("only a single zero based source lends offsets and every rebuilt vector is funded",
             "sole_grant(&mut self.charge)?.extend(bytes)?;", ""),
            ("rebased offsets and borrowed payloads use the same selected source interval",
             "moved_offset(offset.as_usize(), start, length)", "moved_offset(offset.as_usize(), start, 0)"),
            ("one record that is lent holds only its rows",
             "let clear = rtdb_columnar::rows_only_within(batch, memory)?;",
             "let clear: Option<(RecordBatch, Vec<Arc<MemoryReservation>>)> = None;"),
            ("records that are lent together hold only their rows",
             "rtdb_columnar::rows_only_within(page, memory)?.map(",
             "None::<(RecordBatch, Vec<Arc<MemoryReservation>>)>.map("),
            ("a frame of the log holds only its rows",
             "let record = clear_record(record, &mut slice_bodies, &mut reservations, memory)?;\n    Ok(",
             "Ok("),
            ("a frame of a registered schema holds only its rows",
             "let record = clear_record(record, &mut slice_bodies, &mut reservations, memory)?;\n        write",
             "write"),
            ("a put copies documents with anything beside their rows",
             "!rtdb_columnar::array_holds_only_rows(documents.as_ref())?",
             "false"),
            ("a copy of documents does not depend on their size alone",
             "copy) = if hidden || selected",
             "copy) = if selected"),
            ("a page of a tree holds only its rows",
             "if !rtdb_columnar::page_holds_only_rows(&batch)? {",
             "if false {"),
            ("a range of a history holds only its rows",
             "let clear = rtdb_columnar::rows_only_within(batch, self.directory.budget())?;",
             "let clear: Option<(RecordBatch, Vec<Arc<rtdb_budget::memory::MemoryReservation>>)> = None;"),
            ("rows that are gathered for a flush bring nothing else along",
             "?.rows_only(memory)",
             ""),
            ("typed answers hold only their rows",
             "let (batch, _charges) = rtdb_columnar::rows_only_paid(batch, memory)",
             "let (batch, _charges) = Ok::<_, Anomaly>((Cow::Borrowed(batch), Vec::new()))"),
            ("typed rows that are built here are refused if they hold more",
             "if !rtdb_columnar::page_holds_only_rows(batch).map_err(rtdb_wire::status::anomaly)? {",
             "if false {"),
            ("a sum with a null keeps no addend",
             "let result = rtdb_columnar::column_rows_only(result)?;",
             ""),
            ("a join record that is spilled holds only its rows",
             "|(clear, _)| clear);\n        let overflow",
             "|_| batch);\n        let overflow"),
            ("a page that is spilled holds only its rows",
             "|(clear, _)| clear);\n        let options",
             "|_| batch);\n        let options"),
            ("a copy that is still not clear is refused",
             "if array_holds_only_rows(copy.as_ref())? { Ok(copy) } else { Err(layout_error()) }",
             "Ok(copy)"),
            ("only an erase goes past a page that is not clear",
             "if rows_only || memory.may_go_beyond() {",
             "if rows_only || !memory.may_go_beyond() {"),
            ("a page of the cache is judged for each reader",
             "refuse_uncleared(cached.entry.rows_only, memory)?;",
             ""),
            ("a page that a query decodes is judged",
             "refuse_uncleared(rows_only, memory)?;",
             ""),
            ("a page that a scan projects is judged",
             "refuse_uncleared(rtdb_columnar::page_holds_only_rows(&batch)?, memory)?;",
             ""),
            ("a point page goes through the judged page cache",
             "self.admit_page(page, memory, PreparedProjection::new(DataProjection::PutColumns(columns)), true).await",
             "todo!()"),
            ("a page of a point read is judged",
             "file.point_page(page, memory, put_columns).await\n}",
             "todo!()\n}"),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("rows-only", law, original, (mutant,))

    def test_an_answer_of_the_filesystem_store_goes_through_the_sync(self):
        for law, original, mutant in (
            ("an answer syncs its directory unless this handle knows it to be durable",
             "Flush::Known\n",
             "Flush::Known\n        } else if true {\n            Flush::Known\n"),
            ("a read and an absence go through the sync",
             "self.settle(&directory, Unsettled::new(file, found, step))",
             "Ok(file)"),
            ("a create that finds an object syncs its name",
             "None => self.settle(&directory, Unsettled::new(false, true, Step::After)),",
             "None => Ok(false),"),
            ("a deletion that finds nothing syncs its directory",
             "NotFound => Unsettled::new(false, false, Step::After),",
             "NotFound => return Ok(false),"),
            ("a change is counted before it is made",
             "self.file.write_all(&next.to_be_bytes()).map_err(failed)?;",
             ""),
            ("a name is linked only after it is announced",
             "self.announce(&directory)?;\n        let failed = |error| Error::io(self.root.join(key.as_str()), error);\n        match",
             "let failed = |error| Error::io(self.root.join(key.as_str()), error);\n        match"),
            ("a name is replaced only after it is announced",
             "self.announce(&directory)?;\n        let failed = |error| Error::io(self.root.join(key.as_str()), error);\n        let published",
             "let failed = |error| Error::io(self.root.join(key.as_str()), error);\n        let published"),
            ("a name is removed only after it is announced",
             "self.announce(&directory)?;\n        let path",
             "let path"),
            ("a read without the lock looks before it compares the count",
             "if self.is_durable(&directory) { return Ok(file); }",
             "return Ok(file);"),
            ("an unsynced directory observes and settles the child under the lock",
             "return guard.settle(&directory, Unsettled::new(file, found, Step::Before));",
             "return Ok(file);"),
            ("the guard covers the child observation",
             "let guard = guard()?;",
             "let guard = ();"),
            ("a missing ancestor requires a current count or a locked retry",
             "if self.counter_matches(count) {",
             "if true {"),
            ("a read without the lock compares the observed count",
             "self.synced_at(directory).is_some_and(|count| self.counter_matches(count))",
             "self.synced_at(directory).is_some()"),
            ("the count comes from the same observation as the directory",
             "names.directories.contains(directory).then_some(names.count)",
             "Some(names.count)"),
            ("the counter path names the lock under the storage root",
             "counter_path: root.join(CAS_LOCK),",
             "counter_path: root.join(\"other\"),"),
            ("the positional read checks the locked file and the exact length",
             "let read = self.counter.read_at(bytes, 0);",
             "let read = self.counter.read_at(bytes, 1);"),
            ("the other platforms read the current lock name",
             "count_still_current(count, fs::read(self.root.join(CAS_LOCK)).as_deref())",
             "fs::read(self.root.join(CAS_LOCK)).is_ok()"),
            ("an inventory absence needs a current durable directory or a locked sync",
             "if custody == Custody::Durable && self.is_durable(directory) { return Ok(()); }",
             "return Ok(());"),
            ("an absent inventory prefix checks its deciding directory",
             "None => self.cas_lock.confirm_absence(&directory, self.custody),",
             "None => Ok(()),"),
            ("a page of names is told only after the sync",
             "lock.lock(custody)?.settle(&path, Unsettled::new(page, found, Step::Before));",
             "{ let _ = found; Ok::<_, Error>(page) };"),
            ("a listed directory is told only after the sync",
             "let mut ordered = guard.settle(&path, Unsettled::new(ordered, true, Step::Before))?;",
             ""),
            ("the end of an upload is told only after the sync of the stage",
             "match sync_directory(&stage, apple_sync) {",
             "match Ok::<(), std::io::Error>(()) {"),
        ):
            self.check_rejected_replacements("synced-answers", law, original, (mutant,))
        opening = "fn stage_path(root: &Path, stage_id: Uuid) -> PathBuf {\n"
        self.check_forbidden_replacements(
            "synced-answers", "no object is opened past the door", opening,
            (opening + "    let _ = crate::member_directory::open_regular(root, key, caller);\n",
             opening + "    let _ = crate::member_directory::guarded_regular(root, key, caller, || Ok(()));\n"))

    def test_an_edit_of_the_root_register_ends_when_nobody_answers(self):
        for law, original, mutant in (
            ("an edit counts the creates that nobody answered before it sends again",
             "readback::resume(prior, next)", "readback::resume(prior, create_doubt::Next::Decide)"),
            ("an edit counts the creates that nobody answered before it sends again",
             "creates.read(observed.is_some(), unanswered)", "creates.read(observed.is_some(), false)"),
            ("an edit counts the creates that nobody answered before it sends again",
             "creates.unknown_on_read_error(in_doubt.is_some())", "creates.unknown_on_read_error(false)"),
            ("each contested writer edit uses its own epoch checked register, tag and write identity",
             "write.settle(observed.as_ref()), answer", "TaggedSettlement::Landed, answer"),
            ("a refusal after a create that can still land is told as unknown",
             "edit, observed, creates.is_open()).await?", "edit, observed, false).await?"),
            ("an edit counts the creates that nobody answered before it sends again",
             "ControlFlow::Continue(pending) => in_doubt = pending,", "ControlFlow::Continue(_) => in_doubt = None,"),
        ):
            self.check_rejected_replacements("registered-retained-roots", law, original, (mutant,))
