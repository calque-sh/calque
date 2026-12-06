//! Background work on the served generation: publishing, re-encoding,
//! re-cutting, and trimming the log behind them.

use super::*;
use crate::reencode::{BrotliGate, ReencodeOutcome};
use sync_types::ArtifactId;

/// A published artifact of an older cut: retired by its id, planned by its
/// decoded SHA-256.
pub(super) struct OlderCut {
    artifact_id: ArtifactId,
    decoded_sha256: String,
}

/// Whether a re-encode made under `generation` may still be published: that
/// generation is still served, and its artifact is ready. A fence moves the
/// first and a failed fence the second, both under the fence lock.
pub(super) fn admits_reencode(serving: &ServingAuthorization, generation: u64) -> bool {
    serving.generation() == generation && serving.artifact() == ARTIFACT_READY
}

/// What a re-cut made under `generation` must find when it would be
/// published: the rule a re-encode is published under, asked under the same
/// fence lock.
pub(super) fn recut_admission(
    fence_lock: &Arc<RwLock<()>>,
    serving: impl Fn() -> Arc<ServingAuthorization> + Send + Sync + 'static,
    generation: u64,
) -> PublicationAdmission {
    PublicationAdmission {
        lock: Arc::clone(fence_lock),
        admit: Arc::new(move || admits_reencode(&serving(), generation)),
    }
}

/// The background re-cut's configuration, and the source it re-cuts: the
/// served generation's, replaced once a fenced generation's artifact is
/// published.
pub(super) struct Recutter {
    pub(super) config: RecutConfig,
    pub(super) prepared: StdMutex<PreparedLocalSource>,
}

/// What one maintenance pass carries to the next.
#[derive(Default)]
pub(super) struct MaintenanceState {
    pub(super) last_recut_started: Option<Instant>,
    /// A re-cut was started and its encodes have not been seen to finish.
    pub(super) recutting: bool,
    pub(super) tail: TailMeter,
    pub(super) spans: SpanMeter,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum MaintenanceError {
    #[error(transparent)]
    Catalog(#[from] artifact_catalog::CatalogError),
    #[error(transparent)]
    Log(#[from] LogError),
    #[error(transparent)]
    Snapshot(#[from] crate::LocalSnapshotError),
    #[error(transparent)]
    Backend(#[from] LocalBackendError),
}

impl MaintenanceError {
    pub(super) const fn class(&self) -> OperationErrorClass {
        match self {
            Self::Catalog(_) => OperationErrorClass::ArtifactCatalog,
            Self::Log(_) => OperationErrorClass::CanonicalLog,
            Self::Snapshot(_) => OperationErrorClass::ArtifactBuild,
            Self::Backend(_) => OperationErrorClass::Internal,
        }
    }
}

/// Re-encodes the artifact published for `request.query` under `generation`,
/// then encodes its brotli artifact, packed or plain, and publishes each only
/// if [`admits_reencode`] holds for what `serving` holds when the catalog
/// asks, under the fence lock.
#[cfg(test)]
pub(super) async fn reencode_generation(
    request: ReencodeRequest<'_>,
    serving: &StdRwLock<Arc<ServingAuthorization>>,
    generation: u64,
    on_stage: impl FnMut(crate::reencode::ReencodeStage),
) -> Result<ReencodeOutcomes, ReencodeError> {
    crate::reencode::reencode_and_publish_brotli(
        request,
        || admits_reencode(&current_serving(serving), generation),
        on_stage,
    )
    .await
}

impl LocalBackend {
    /// Publishes the fenced generation's artifact off the request path, and
    /// marks the generation servable, or failed, when that finishes.
    pub(super) fn spawn_publication(
        &self,
        prepared: PreparedLocalSource,
        serving: Arc<ServingAuthorization>,
    ) {
        let Some(revocation) = self.inner.revocation.as_ref() else {
            serving.set_artifact(ARTIFACT_FAILED);
            return;
        };
        let publisher = Arc::clone(&revocation.publisher);
        let published = Arc::clone(&serving);
        let backend = self.clone();
        let spawned = std::thread::Builder::new()
            .name("calque-generation-publish".to_owned())
            .spawn(move || {
                let outcome = publisher.publish(&prepared);
                if let Err(failure) = &outcome {
                    tracing::error!(
                        generation = prepared.policy.generation(),
                        error = %failure.detail,
                        state_must_be_destroyed = failure.state_must_be_destroyed,
                        "the fenced generation's artifact was not published"
                    );
                }
                published.set_artifact(if outcome.is_ok() {
                    ARTIFACT_READY
                } else {
                    ARTIFACT_FAILED
                });
                if outcome.is_ok() {
                    if let Some(recutter) = backend.inner.recut.as_ref() {
                        *recutter
                            .prepared
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) = prepared.clone();
                    }
                    backend.spawn_reencode(&prepared);
                }
            });
        if spawned.is_err() {
            serving.set_artifact(ARTIFACT_FAILED);
        }
    }

    /// Re-encodes the artifact published for `prepared` on a thread of its
    /// own, after cancelling any re-encode still running. The result is
    /// published only while `prepared`'s generation is still served and its
    /// artifact is ready.
    pub fn spawn_reencode(&self, prepared: &PreparedLocalSource) {
        self.spawn_reencode_in(prepared, false);
    }

    /// [`Self::spawn_reencode`] in the background class, for a re-cut's
    /// artifact.
    pub(super) fn spawn_recut_reencode(&self, prepared: &PreparedLocalSource) {
        self.spawn_reencode_in(prepared, true);
    }

    pub(super) fn spawn_reencode_in(&self, prepared: &PreparedLocalSource, lowered: bool) {
        let Some(reencoder) = self.inner.reencoder.as_ref() else {
            return;
        };
        let generation = prepared.policy.generation();
        let query = match published_query_for(prepared) {
            Ok(query) => query,
            Err(error) => {
                tracing::warn!(generation, %error, "the published artifact was not re-encoded");
                return;
            }
        };
        self.inner.subsets.serve(prepared);
        let cancellation = reencoder.replace();
        let span = reencoder.begin_encoding();
        let backend = self.clone();
        let prepared = prepared.clone();
        let spawned = std::thread::Builder::new()
            .name("calque-artifact-reencode".to_owned())
            .spawn(move || {
                if lowered {
                    crate::background::lower_current_thread("the re-encode");
                }
                backend.run_reencode(&prepared, &query, &cancellation, &span, lowered);
            });
        if let Err(error) = spawned {
            tracing::warn!(generation, %error, "the published artifact was not re-encoded");
        }
    }

    /// Copies the artifact of each table set pages asked for out of the
    /// newest cut, re-encodes the cut's artifact, then the copies, and only
    /// then retires the artifacts they replace, so a page planned meanwhile
    /// finds one. A re-cut's brotli encodes start only where maintenance
    /// projects that they end before the next re-cut, and are otherwise left
    /// for it to start later.
    pub(super) fn run_reencode(
        &self,
        prepared: &PreparedLocalSource,
        query: &PublishedArtifactQuery,
        cancellation: &CancellationToken,
        span: &EncodingSpan,
        recut: bool,
    ) {
        let Some(reencoder) = self.inner.reencoder.as_ref() else {
            return;
        };
        let gate = recut.then(|| BrotliGate::new(&reencoder.brotli));
        let generation = prepared.policy.generation();
        let _serial = reencoder
            .serial
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cancellation.is_cancelled() {
            return;
        }
        let runtime = match crate::background::current_thread_runtime() {
            Ok(runtime) => runtime,
            Err(error) => {
                tracing::warn!(generation, %error, "the published artifact was not re-encoded");
                return;
            }
        };
        let newest = SqliteArtifactCatalog::open(&reencoder.config.catalog_path)
            .and_then(|catalog| catalog.published(query))
            .map(|published| newest_cut(&published, &self.inner.activated));
        let cut = match newest {
            Ok(Some(newest)) => newest.cursor,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(generation, %error, "the published artifact was not re-encoded");
                return;
            }
        };
        // The copies come first: each is a fraction of the cut's bytes at the
        // level a new cut is published with, and a page that asks for its
        // tables is planned it while the slower encodes below run.
        let subsets = SubsetCut::new(prepared, query.clone(), cut.clone()).map(|subset_cut| {
            let copied = self.copy_subsets(
                &runtime,
                &subset_cut,
                &self.inner.subsets.sets(),
                cancellation,
            );
            (subset_cut, copied)
        });
        let outcome = runtime.block_on(reencode_leaving_replaced(
            ReencodeRequest {
                state_root: &reencoder.config.state_root,
                catalog_path: &reencoder.config.catalog_path,
                store: self.inner.store.as_ref(),
                query,
                cut: &cut,
                fence: &self.inner.fence_lock,
                cancellation,
                brotli: gate.as_ref(),
            },
            || admits_reencode(&current_serving(&self.inner.serving), generation),
            |_| {},
        ));
        let mut brotli_published = false;
        let mut replaced = match outcome {
            Ok((ReencodeOutcomes { zstd, brotli }, replaced)) => {
                match zstd {
                    Ok(outcome) => tracing::info!(
                        target: "calque::preparation",
                        generation,
                        ?outcome,
                        "re-encode finished"
                    ),
                    Err(error) => tracing::warn!(
                        generation,
                        %error,
                        "the published artifact was not re-encoded"
                    ),
                }
                match brotli {
                    Ok(ReencodeOutcome::Deferred) => tracing::info!(
                        target: "calque::preparation",
                        generation,
                        "brotli encode deferred"
                    ),
                    Ok(outcome) => {
                        brotli_published = matches!(outcome, ReencodeOutcome::Published { .. });
                        tracing::info!(
                            target: "calque::preparation",
                            generation,
                            ?outcome,
                            "brotli encode finished"
                        );
                    }
                    Err(error) => tracing::warn!(
                        generation,
                        %error,
                        "the brotli artifact was not published"
                    ),
                }
                replaced
            }
            Err(ReencodeError::Cancelled) => {
                tracing::info!(generation, "re-encode cancelled");
                if let Some(gate) = &gate {
                    gate.ended(false, true);
                }
                return;
            }
            Err(error) => {
                tracing::warn!(generation, %error, "the published artifact was not re-encoded");
                Vec::new()
            }
        };
        replaced.extend(subsets.map_or_else(Vec::new, |(cut, copied)| {
            self.encode_subsets(&runtime, &cut, &copied, cancellation, gate.as_ref())
        }));
        if let Some(gate) = &gate {
            gate.ended(brotli_published, cancellation.is_cancelled());
        }
        span.close();
        self.retire_replaced(&runtime, &replaced, cancellation);
    }

    /// Starts the thread that, every `MAINTENANCE_INTERVAL`, measures the
    /// canonical log against the newest cut of the served scope: it re-cuts
    /// the scope once the tail is due, retires the older cuts' artifacts that
    /// the keep ratio does not keep and no plan pins, and trims the log behind
    /// the oldest cut still needed.
    pub fn spawn_recut(&self) {
        let Some(recutter) = self.inner.recut.as_ref() else {
            return;
        };
        let cancellation = recutter.config.cancellation.clone();
        let backend = self.clone();
        let spawned = std::thread::Builder::new()
            .name("calque-log-maintenance".to_owned())
            .spawn(move || backend.run_maintenance(&cancellation));
        if let Err(error) = spawned {
            tracing::warn!(%error, "the canonical log is neither trimmed nor re-cut");
        }
    }

    pub(super) fn run_maintenance(&self, cancellation: &CancellationToken) {
        let Some(recutter) = self.inner.recut.as_ref() else {
            return;
        };
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => {
                tracing::warn!(%error, "the canonical log is neither trimmed nor re-cut");
                return;
            }
        };
        let mut state = MaintenanceState::default();
        while !cancellation.is_cancelled() {
            if let Err(error) = self.maintain(recutter, &runtime, &mut state) {
                self.report_maintenance_error(&error);
            }
            runtime.block_on(async {
                tokio::select! {
                    () = cancellation.cancelled() => {}
                    () = tokio::time::sleep(MAINTENANCE_INTERVAL) => {}
                }
            });
        }
    }

    /// One maintenance pass. Everything that reads the plans and pins or
    /// moves the log floor holds the catalog lock, which a bootstrap holds
    /// from its log read through its retention lease, so no plan is ever cut
    /// from under its own planning.
    pub(super) fn maintain(
        &self,
        recutter: &Recutter,
        runtime: &tokio::runtime::Runtime,
        state: &mut MaintenanceState,
    ) -> Result<(), MaintenanceError> {
        if let Some(tenants) = self.inner.tenants.as_ref() {
            return self.maintain_tenants(tenants);
        }
        let encoding = self
            .inner
            .reencoder
            .as_ref()
            .is_some_and(Reencoder::is_encoding);
        if state.recutting && !encoding {
            state.recutting = false;
            self.inner.metrics.record_artifact_recut_in_progress(false);
        }
        let fences = recutter.config.publisher.fences();
        let serving = self.serving();
        let prepared = recutter
            .prepared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let generation = prepared.policy.generation();
        if serving.artifact() != ARTIFACT_READY || serving.generation() != generation {
            return Ok(());
        }
        let query = published_query_for(&prepared)?;
        let now = now_unix_micros()?;
        let now_ms = now / 1_000;
        let (newest, newest_digests, older) = {
            let catalog = self.inner.catalog.blocking_lock();
            let Some(newest) =
                newest_cut(&catalog.artifacts.published(&query)?, &self.inner.activated)
            else {
                return Ok(());
            };
            // Every table set's artifacts, so a part of the served tables is
            // plannable and retired with its cut.
            let published = catalog
                .artifacts
                .published_for_cache_key(&query.cache_key)?;
            let newest_digests: BTreeSet<String> = published
                .iter()
                .map(ValidatedArtifactManifest::manifest)
                .filter(|manifest| manifest.pit.snapshot_cursor == newest.cursor)
                .map(|manifest| manifest.decoded.sha256.clone())
                .collect();
            let older = self.older_cuts(&published, &newest);
            (newest, newest_digests, older)
        };

        let policy = recutter.config.policy;
        let bounds = self.inner.log.blocking_lock().bounds()?;
        let head = bounds.head.sequence;
        let bytes_between = |after, through| {
            self.inner
                .log
                .blocking_lock()
                .entry_bytes_between(after, through)
        };
        let tail_bytes = state.tail.measure(newest.sequence, head, bytes_between)?;
        state.spans.ending_at(newest.sequence);
        let sorted = sort_older_cuts(
            &policy,
            &newest,
            tail_bytes,
            bounds.minimum_retained.sequence,
            older,
            |sequence| {
                state
                    .spans
                    .between(sequence, newest.sequence, bytes_between)
            },
        )?;
        // At a keep ratio of 0 the planner plans the newest cut as it did
        // before hints, and the newest digest is left out with the rest: once
        // a re-cut publishes, it names an older cut until the next pass.
        let mut plannable = BTreeSet::new();
        if policy.keep_ratio > 0.0 {
            plannable = newest_digests;
            plannable.extend(sorted.kept.into_iter().map(|cut| cut.decoded_sha256));
        }
        let retired: Vec<ArtifactId> = sorted
            .retired
            .into_iter()
            .map(|cut| cut.artifact_id)
            .collect();
        // A store or catalog that keeps failing here must not stop the trim
        // below, or the log would grow for as long as it fails.
        if let Err(error) = self.retire_cuts(runtime, plannable, &retired, now_ms) {
            self.report_maintenance_error(&error);
        }
        let tail = self.inner.tail.as_deref();
        let floor = retention_floor(sorted.kept_from, tail.and_then(ChangeTail::head));
        let retained = self.trim_log(bounds.minimum_retained.sequence, floor)?;
        let tail_entries = head.saturating_sub(newest.sequence);
        self.inner.metrics.record_canonical_log_retention(
            tail_entries,
            tail_bytes,
            head.saturating_add(1).saturating_sub(retained),
            policy.threshold_bytes(newest.decoded_bytes),
        );

        // A re-cut's brotli encodes start only where they would end before
        // the next re-cut; under steady writes they never would, and that
        // re-cut would cancel them. Once writes slow enough, maintenance
        // starts the ones left for later.
        if let Some(reencoder) = self.inner.reencoder.as_ref() {
            let cut_age = newest.cut_at.map(|at| {
                Duration::from_micros(u64::try_from(now.saturating_sub(at)).unwrap_or(0))
            });
            let fits = policy.brotli_fits(
                tail_bytes,
                newest.decoded_bytes,
                cut_age,
                state.last_recut_started.map(|started| started.elapsed()),
                reencoder.brotli.estimate(),
            );
            reencoder.brotli.project(fits);
            if fits && !encoding && reencoder.brotli.take_deferred(&newest.cursor) {
                tracing::info!(
                    target: "calque::preparation",
                    generation,
                    tail_entries,
                    "deferred brotli encode started"
                );
                self.spawn_recut_reencode(&prepared);
            }
        }

        // A due re-cut does not wait for the newest cut's encodes, and cancels
        // them: under steady writes the tail stays bounded by the interval
        // however long an encode would take, and a re-cut's build never runs
        // beside the encode of the cut it replaces.
        if !policy.due(tail_bytes, newest.decoded_bytes)
            || !policy.rested(
                newest.cut_at,
                now,
                state.last_recut_started.map(|started| started.elapsed()),
            )
        {
            return Ok(());
        }
        self.cancel_reencode();
        let started = Instant::now();
        state.last_recut_started = Some(started);
        state.recutting = true;
        self.inner.metrics.record_artifact_recut_in_progress(true);
        tracing::info!(
            target: "calque::preparation",
            generation,
            tail_entries,
            tail_bytes,
            "re-cut started"
        );
        let backend = self.clone();
        let admission = recut_admission(
            &self.inner.fence_lock,
            move || backend.serving(),
            generation,
        );
        match recutter
            .config
            .publisher
            .recut(&prepared, admission, fences)
        {
            Ok(manifest) => {
                self.inner.metrics.record_artifact_recut();
                tracing::info!(
                    target: "calque::preparation",
                    generation,
                    artifact = %manifest.manifest().artifact_id,
                    tail_entries,
                    tail_bytes,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "re-cut published"
                );
                self.spawn_recut_reencode(&prepared);
            }
            Err(failure) => {
                state.recutting = false;
                self.inner.metrics.record_artifact_recut_in_progress(false);
                if failure.preempted {
                    tracing::info!(
                        target: "calque::preparation",
                        generation,
                        "the re-cut gave way to a fenced generation"
                    );
                } else {
                    tracing::warn!(
                        generation,
                        error = %failure.detail,
                        "the re-cut was not published"
                    );
                    self.inner
                        .metrics
                        .record_error(OperationErrorClass::ArtifactBuild);
                    // The newest cut is still the one served: its encodes,
                    // cancelled when the re-cut started, go on.
                    self.spawn_recut_reencode(&prepared);
                }
            }
        }
        Ok(())
    }

    /// A partitioned scope's pass. There is no source-wide cut to re-cut or
    /// retire: the log is kept for every tenant's cut and running build, the
    /// tenant follower and the change tail, and each plan's lease keeps it
    /// for the plan.
    pub(super) fn maintain_tenants(&self, tenants: &Tenants) -> Result<(), MaintenanceError> {
        let floor = retention_floor(
            tenants.retained_after(),
            self.inner.tail.as_deref().and_then(ChangeTail::head),
        );
        let bounds = self.inner.log.blocking_lock().bounds()?;
        let retained = self.trim_log(bounds.minimum_retained.sequence, floor)?;
        let head = bounds.head.sequence;
        // The tail gauges follow the warm tenant whose log since its cut is
        // longest against its artifact.
        let tail = tenants.longest_tail();
        self.inner.metrics.record_canonical_log_retention(
            tail.as_ref()
                .map_or(0, |tail| head.saturating_sub(tail.cut_sequence)),
            tail.as_ref().map_or(0, |tail| tail.tail_bytes),
            head.saturating_add(1).saturating_sub(retained),
            tail.as_ref().map_or(0, |tail| tail.threshold_bytes),
        );
        Ok(())
    }

    /// Trims the log from `retained` toward `floor` under the catalog lock,
    /// and drops what it trimmed from the change tail.
    pub(super) fn trim_log(&self, retained: u64, floor: u64) -> Result<u64, LogError> {
        let tail = self.inner.tail.as_deref();
        trim(retained, floor, |minimum| {
            let _catalog = self.inner.catalog.blocking_lock();
            let mut log = self.inner.log.blocking_lock();
            log.retain_from(minimum)?;
            let retained = log.minimum_retained()?.sequence;
            if let Some(tail) = tail {
                tail.trimmed(retained);
            }
            Ok(retained)
        })
    }

    /// Every published artifact of a cut older than `newest`, with the
    /// sequence of its cut, or none for a cursor this source cannot read.
    pub(super) fn older_cuts(
        &self,
        published: &[ValidatedArtifactManifest],
        newest: &NewestCut,
    ) -> Vec<(OlderCut, Option<u64>)> {
        published
            .iter()
            .map(ValidatedArtifactManifest::manifest)
            .filter(|manifest| manifest.pit.snapshot_cursor != newest.cursor)
            .map(|manifest| {
                let sequence = self
                    .inner
                    .activated
                    .cursor_codec()
                    .decode_for_epoch(
                        &manifest.pit.snapshot_cursor,
                        self.inner.activated.source_epoch(),
                    )
                    .ok()
                    .map(|position| position.sequence);
                let cut = OlderCut {
                    artifact_id: manifest.artifact_id.clone(),
                    decoded_sha256: manifest.decoded.sha256.clone(),
                };
                (cut, sequence)
            })
            .collect()
    }

    /// Makes `plannable` the cuts a hint may name, retires each of
    /// `artifacts` that no plan pins, and deletes the retired cuts' objects.
    /// A re-encode may have retired or deleted one since the pass read the
    /// catalog.
    pub(super) fn retire_cuts(
        &self,
        runtime: &tokio::runtime::Runtime,
        plannable: BTreeSet<String>,
        artifacts: &[ArtifactId],
        now_ms: i64,
    ) -> Result<(), MaintenanceError> {
        let mut catalog = self.inner.catalog.blocking_lock();
        catalog.plannable_cuts = plannable;
        for artifact in artifacts {
            match catalog
                .artifacts
                .retire(artifact, now_ms, "a newer cut replaces it")
            {
                Ok(_)
                | Err(
                    artifact_catalog::CatalogError::ArtifactPinnedByPlan { .. }
                    | artifact_catalog::CatalogError::UnknownArtifact(_),
                ) => {}
                Err(error) => return Err(error.into()),
            }
        }
        runtime.block_on(
            catalog
                .artifacts
                .delete_retired(self.inner.store.as_ref(), now_ms),
        )?;
        Ok(())
    }

    pub(super) fn report_maintenance_error(&self, error: &MaintenanceError) {
        tracing::warn!(%error, "canonical-log maintenance failed; the next pass retries");
        self.inner.metrics.record_error(error.class());
    }

    pub(super) fn cancel_reencode(&self) {
        if let Some(reencoder) = self.inner.reencoder.as_ref() {
            reencoder.cancel();
        }
    }
}
