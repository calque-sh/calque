//! The background re-encodes of a published artifact.
//!
//! A publication encodes its zstd object at level 12, which keeps preparation
//! short. Once the artifact is published, one thread publishes a second
//! artifact for the same cut, which adds one large-window brotli stream to the
//! published manifest: of the packer's body where [`packs`] says to pack and
//! the packer shortens it, and of the decoded object otherwise. Bootstrap's
//! cost order then hands every later plan that smaller object, so it is
//! encoded first. The same thread then encodes the decoded object again at
//! level 19, for a client that takes no brotli, and publishes a third artifact
//! whose manifest differs from the second only in its id and its zstd
//! representation. A plan made before keeps its grant on the object it was
//! given, and both older artifacts are retired once no plan pins them.

use std::{
    fs::File,
    io::Write,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex as StdMutex, OnceLock, PoisonError,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use artifact_catalog::{
    BuildLease, CatalogError, PublishOutcome, PublishedArtifactQuery, SqliteArtifactCatalog,
};
use artifact_contract::{
    ArtifactRepresentation, DecodedArtifactFormat, ManifestError, RepresentationEncoding,
    ValidatedArtifactManifest,
};
use blob_store::{ManagedBlobStore, ObjectMetadata, StorageError};
use snapshot_pipeline::{
    encode_brotli_large_window_controlled, encode_packed_brotli_large_window_controlled,
    pack_artifact_controlled, reencode_zstd_controlled, RepresentationError, BROTLI_QUALITY,
    REENCODED_ZSTD_LEVEL,
};
use sync_types::{ArtifactId, IdentifierError, ObjectId, OpaqueCursor};
use thiserror::Error;
use tokio::{io::AsyncReadExt, sync::RwLock};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::state::snapshot_workspace_root;

/// A re-encode's build lease, held from registration to publication: one
/// object's upload and the verification of up to three.
pub(crate) const REENCODE_LEASE_MS: i64 = 10 * 60 * 1000;
/// How long the cleanup of a refused or failed re-encode may hold its lease.
const CLEANUP_LEASE_MS: i64 = 60 * 1000;
/// The longest a retirement waits on a plan's pin before it asks again.
const RETIRE_RETRY: Duration = Duration::from_secs(60);
const DOWNLOAD_BUFFER_BYTES: usize = 1024 * 1024;

/// What `calque dev` and `calque serve` hand `LocalBackend` to re-encode each
/// artifact they publish.
pub struct ReencodeConfig {
    pub state_root: PathBuf,
    /// Opened afresh for each re-encode, beside the handle bootstrap plans
    /// from, as a fenced generation's publication opens it.
    pub catalog_path: PathBuf,
    /// The process's own: cancelling it stops any re-encode.
    pub cancellation: CancellationToken,
}

/// The one re-encode a process runs at a time.
pub(crate) struct Reencoder {
    pub(crate) config: ReencodeConfig,
    /// Held for a whole re-encode, so a second waits for the first to end.
    pub(crate) serial: StdMutex<()>,
    /// The running re-encode's token. A fence cancels it, and each new
    /// re-encode cancels the one before.
    current: StdMutex<CancellationToken>,
    /// Re-encodes spawned whose encodes are not over yet. While any is, the
    /// re-cut gauge reads in progress.
    encoding: Arc<AtomicUsize>,
    /// When a re-cut's brotli encodes run.
    pub(crate) brotli: BrotliSchedule,
}

/// Whether a re-cut's brotli encodes start now, or are left for later
/// because the next re-cut would cancel them first. Maintenance projects that
/// each pass, from what the last of them took.
pub(crate) struct BrotliSchedule {
    fits: AtomicBool,
    /// How long a re-cut's brotli encodes last took, from the first's start
    /// to the last's end; after a cancel, at least as long as they had run.
    estimate: StdMutex<Option<Duration>>,
    /// The cut whose brotli encodes were left for later.
    deferred: StdMutex<Option<OpaqueCursor>>,
}

impl Default for BrotliSchedule {
    fn default() -> Self {
        Self {
            fits: AtomicBool::new(true),
            estimate: StdMutex::default(),
            deferred: StdMutex::default(),
        }
    }
}

impl BrotliSchedule {
    pub(crate) fn estimate(&self) -> Option<Duration> {
        *self.estimate.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records maintenance's projection for the newest cut.
    pub(crate) fn project(&self, fits: bool) {
        self.fits.store(fits, Ordering::Release);
    }

    /// Whether the brotli encodes of `cut` were left for later, forgetting
    /// that they were. A newer cut forgets an older one's.
    pub(crate) fn take_deferred(&self, cut: &OpaqueCursor) -> bool {
        self.deferred
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .is_some_and(|deferred| deferred == *cut)
    }
}

/// One re-cut re-encode's decision on its brotli encodes, made when the
/// first is about to start and kept for the rest.
pub(crate) struct BrotliGate<'a> {
    schedule: &'a BrotliSchedule,
    starts: OnceLock<Option<Instant>>,
    /// When the last brotli encode to end ended, and whether one runs.
    last: StdMutex<(Option<Instant>, bool)>,
}

impl<'a> BrotliGate<'a> {
    pub(crate) fn new(schedule: &'a BrotliSchedule) -> Self {
        Self {
            schedule,
            starts: OnceLock::new(),
            last: StdMutex::default(),
        }
    }

    /// Whether the brotli encodes of `cut` start now. The first call decides,
    /// and a cut left for later is recorded for maintenance to start again.
    fn admits(&self, cut: &OpaqueCursor) -> bool {
        let admitted = self
            .starts
            .get_or_init(|| {
                if self.schedule.fits.load(Ordering::Acquire) {
                    Some(Instant::now())
                } else {
                    *self
                        .schedule
                        .deferred
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner) = Some(cut.clone());
                    None
                }
            })
            .is_some();
        if admitted {
            self.last.lock().unwrap_or_else(PoisonError::into_inner).1 = true;
        }
        admitted
    }

    /// Marks the end of one brotli encode, whatever its outcome.
    fn brotli_ended(&self) {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = (Some(Instant::now()), false);
    }

    /// Records how long the brotli encodes took, once the re-encode ends: in
    /// full when they published, and as a floor when they were cancelled.
    /// The span ends with the last brotli encode, so the level-19 encodes
    /// that follow it do not count, unless one was still running.
    pub(crate) fn ended(&self, published: bool, cancelled: bool) {
        let Some(Some(started)) = self.starts.get() else {
            return;
        };
        let took = match *self.last.lock().unwrap_or_else(PoisonError::into_inner) {
            (Some(last), false) => last.saturating_duration_since(*started),
            _ => started.elapsed(),
        };
        let mut estimate = self
            .schedule
            .estimate
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if cancelled {
            *estimate = Some(estimate.map_or(took, |estimate| estimate.max(took)));
        } else if published {
            *estimate = Some(took);
        }
    }
}

/// One spawned re-encode's share of [`Reencoder::is_encoding`], given back
/// once, when its encodes are over or it ends.
pub(crate) struct EncodingSpan {
    encoding: Arc<AtomicUsize>,
    open: std::cell::Cell<bool>,
}

impl EncodingSpan {
    pub(crate) fn close(&self) {
        if self.open.replace(false) {
            self.encoding.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl Drop for EncodingSpan {
    fn drop(&mut self) {
        self.close();
    }
}

impl Reencoder {
    pub(crate) fn new(config: ReencodeConfig) -> Self {
        let current = config.cancellation.child_token();
        Self {
            config,
            serial: StdMutex::new(()),
            current: StdMutex::new(current),
            encoding: Arc::default(),
            brotli: BrotliSchedule::default(),
        }
    }

    pub(crate) fn is_encoding(&self) -> bool {
        self.encoding.load(Ordering::Acquire) > 0
    }

    /// Counts a re-encode from the moment it is spawned; the span the spawned
    /// thread holds gives the count back.
    pub(crate) fn begin_encoding(&self) -> EncodingSpan {
        self.encoding.fetch_add(1, Ordering::AcqRel);
        EncodingSpan {
            encoding: Arc::clone(&self.encoding),
            open: std::cell::Cell::new(true),
        }
    }

    /// Cancels the running re-encode, if any.
    pub(crate) fn cancel(&self) {
        self.current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cancel();
    }

    /// The running re-encode's token, which work that runs after it on the
    /// same thread shares, so that what cancels the one cancels the other.
    pub(crate) fn current(&self) -> CancellationToken {
        self.current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Cancels the running re-encode and returns the token of the next.
    pub(crate) fn replace(&self) -> CancellationToken {
        let next = self.config.cancellation.child_token();
        let previous = std::mem::replace(
            &mut *self.current.lock().unwrap_or_else(PoisonError::into_inner),
            next.clone(),
        );
        previous.cancel();
        next
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReencodeStage {
    /// The published decoded object is local, and the encode starts.
    Encoding,
    /// The re-encoded object is uploaded, and its publication waits for the
    /// fence lock.
    Admitting,
    /// The decoded object is on disk again, the rule packs it, and the pack is
    /// about to start.
    Packing,
    /// The brotli encode is about to start, of the packed body or of the
    /// decoded object.
    BrotliEncoding,
    /// The brotli object is uploaded and the catalog is about to ask `admit`.
    BrotliAdmitting,
    /// The encodes are over, and what they replace is about to be retired.
    #[cfg(test)]
    Retiring,
    /// The published artifact is local, and an artifact of some of its
    /// tables is about to be written from it.
    Subsetting,
    /// That artifact is uploaded, and its publication waits for the fence
    /// lock.
    SubsetAdmitting,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReencodeOutcome {
    /// The re-encoded artifact is published, and every artifact it replaces
    /// is retired.
    Published { artifact: ArtifactId },
    /// This cut's re-encoded artifact was published before; what it replaces
    /// is now retired.
    AlreadyPublished,
    /// Nothing is published for this query at a publication's own level.
    NothingToReencode,
    /// The brotli encode was left for later: the next re-cut was projected
    /// to start before it would end.
    Deferred,
    /// The catalog refused the publication: the generation it was re-encoded
    /// under is retired. Nothing was published, and its object is deleted.
    Refused,
}

#[derive(Debug, Error)]
pub(crate) enum ReencodeError {
    #[error("the re-encode was cancelled")]
    Cancelled,
    #[error("the published artifact {0} has no {1:?} representation")]
    MissingRepresentation(ArtifactId, RepresentationEncoding),
    #[error("the store has no object {0}")]
    MissingObject(ObjectId),
    #[error("the re-encode's decoded chunks differ from the published manifest's")]
    ChunksDiffer,
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Encode(#[from] RepresentationError),
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error(transparent)]
    Identifier(#[from] IdentifierError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("the system clock is before 1970 or past 2262")]
    Clock,
    #[error(transparent)]
    Plan(#[from] snapshot_builder::SnapshotPlanError),
    #[error(transparent)]
    Schema(#[from] snapshot_builder::DirectColumnarCopyError),
    #[error(transparent)]
    Columnar(#[from] direct_columnar::EncodeError),
    #[error("the published artifact's header names another plan than the served one")]
    ParentIdentity,
}

#[derive(Clone, Copy)]
pub(crate) struct ReencodeRequest<'a> {
    pub(crate) state_root: &'a Path,
    pub(crate) catalog_path: &'a Path,
    pub(crate) store: &'a dyn ManagedBlobStore,
    pub(crate) query: &'a PublishedArtifactQuery,
    /// Only the artifacts `query` publishes at this cut are re-encoded or
    /// retired; an older cut's go once a newer cut replaces them.
    pub(crate) cut: &'a OpaqueCursor,
    /// The backend's fence lock, held shared while the catalog asks `admit`.
    pub(crate) fence: &'a RwLock<()>,
    pub(crate) cancellation: &'a CancellationToken,
    /// A re-cut's: whether its brotli encodes start now. Every other
    /// re-encode runs them.
    pub(crate) brotli: Option<&'a BrotliGate<'a>>,
}

/// One stage's outcome, and the published artifacts its result replaces.
struct Staged {
    outcome: ReencodeOutcome,
    replaced: Vec<ValidatedArtifactManifest>,
}

impl Staged {
    fn nothing(outcome: ReencodeOutcome) -> Self {
        Self {
            outcome,
            replaced: Vec::new(),
        }
    }
}

/// Re-encodes the zstd object of the artifact published for `request.query`
/// at [`REENCODED_ZSTD_LEVEL`], in the artifact that carries a brotli object
/// where one is published, and publishes the result if `admit` holds when the
/// catalog asks.
async fn zstd_stage(
    request: ReencodeRequest<'_>,
    admit: &impl Fn() -> bool,
    on_stage: &mut impl FnMut(ReencodeStage),
) -> Result<Staged, ReencodeError> {
    let ReencodeRequest {
        state_root,
        catalog_path,
        store,
        query,
        cut,
        fence,
        cancellation,
        brotli: _,
    } = request;
    let mut catalog = SqliteArtifactCatalog::open(catalog_path)?;
    let (reencoded, replaced): (Vec<_>, Vec<_>) = published_at(&catalog, query, cut)?
        .into_iter()
        .partition(|manifest| zstd_level(manifest) == Some(REENCODED_ZSTD_LEVEL));
    if !reencoded.is_empty() {
        return Ok(Staged {
            outcome: ReencodeOutcome::AlreadyPublished,
            replaced,
        });
    }
    // A signed manifest cannot be rewritten without its key, and local
    // publications are unsigned.
    let unsigned = || {
        replaced
            .iter()
            .filter(|manifest| manifest.manifest().signature.is_none())
    };
    let Some(source) = unsigned()
        .find(|manifest| carries_brotli(manifest))
        .or_else(|| unsigned().next())
    else {
        return Ok(Staged::nothing(ReencodeOutcome::NothingToReencode));
    };
    let identity = representation(source, RepresentationEncoding::Identity)?;
    let zstd = representation(source, RepresentationEncoding::Zstd)?;
    let decoded = &source.manifest().decoded;

    let work = WorkDirectory::create(
        &snapshot_workspace_root(state_root).join(format!("reencode-{}", Uuid::new_v4().simple())),
    )?;
    let decoded_path = work.path.join("decoded");
    download(store, &identity.object_id, &decoded_path, cancellation).await?;
    on_stage(ReencodeStage::Encoding);
    let started = Instant::now();
    // One byte under the object it replaces: an encode no smaller fails
    // rather than publishing a second copy of the same cost.
    let (encoded, chunks) = reencode_zstd_controlled(
        &decoded_path,
        decoded.bytes,
        &decoded.sha256,
        zstd.encoded_bytes.saturating_sub(1),
        cancellation,
    )
    .map_err(|error| cancelled_or(cancellation, error.into()))?;
    let encode_ms = started.elapsed().as_millis();
    let DecodedArtifactFormat::DirectColumnar {
        chunks: published_chunks,
        ..
    } = &decoded.format;
    if published_chunks.sha256 != chunks {
        return Err(ReencodeError::ChunksDiffer);
    }

    let mut manifest = source.manifest().clone();
    manifest.artifact_id = ArtifactId::new(format!(
        "{}.zstd-{REENCODED_ZSTD_LEVEL}",
        manifest.artifact_id.as_str()
    ))?;
    let dropped = with_level_19(&mut manifest.representations, encoded.manifest());
    if dropped {
        tracing::info!(
            target: "calque::preparation",
            artifact = %manifest.artifact_id,
            encoded_bytes = encoded.manifest().encoded_bytes,
            "the brotli object is no smaller than the level-19 one, which replaces it"
        );
    }
    let manifest = ValidatedArtifactManifest::parse(&serde_json::to_vec(&manifest)?)?;
    if cancellation.is_cancelled() {
        return Err(ReencodeError::Cancelled);
    }

    let owner = format!("reencode-{}", Uuid::new_v4().simple());
    let lease = catalog.register_build(&manifest, &owner, now_ms()?, REENCODE_LEASE_MS)?;
    let published = upload_and_publish(
        &mut catalog,
        store,
        &lease,
        &[(encoded.manifest(), encoded.path())],
        fence,
        admit,
        on_stage,
        ReencodeStage::Admitting,
    )
    .await;
    match published {
        Ok(_) => {}
        Err(error) => {
            abandon(&mut catalog, store, &lease, &owner).await?;
            return match error {
                ReencodeError::Catalog(CatalogError::PublicationRefused(_)) => {
                    Ok(Staged::nothing(ReencodeOutcome::Refused))
                }
                error => Err(cancelled_or(cancellation, error)),
            };
        }
    }
    tracing::info!(
        target: "calque::preparation",
        artifact = %manifest.manifest().artifact_id,
        replaced = %source.manifest().artifact_id,
        encoded_bytes = encoded.manifest().encoded_bytes,
        replaced_bytes = zstd.encoded_bytes,
        encode_ms = encode_ms as u64,
        "re-encoded artifact published"
    );
    drop(encoded);
    drop(work);
    let artifact = manifest.manifest().artifact_id.clone();
    Ok(Staged {
        outcome: ReencodeOutcome::Published { artifact },
        replaced,
    })
}

/// The published artifact a brotli representation is added to: the level-19
/// one where a deferred brotli encode follows it, and otherwise the one the
/// publication made. A signed one only its key could rewrite.
fn brotli_source(published: &[ValidatedArtifactManifest]) -> Option<&ValidatedArtifactManifest> {
    let unsigned = || {
        published
            .iter()
            .filter(|manifest| manifest.manifest().signature.is_none())
    };
    unsigned()
        .find(|manifest| zstd_level(manifest) == Some(REENCODED_ZSTD_LEVEL))
        .or_else(|| unsigned().next())
}

fn is_brotli(representation: &ArtifactRepresentation) -> bool {
    matches!(
        representation.encoding,
        RepresentationEncoding::BrotliLargeWindow | RepresentationEncoding::PackedBrotliLargeWindow
    )
}

fn carries_brotli(manifest: &ValidatedArtifactManifest) -> bool {
    manifest.manifest().representations.iter().any(is_brotli)
}

/// Puts `level_19` in place of the zstd object among `representations`, and
/// drops a brotli object that is no smaller than it, which it returns
/// whether it did. Bootstrap hands a client that names brotli the brotli
/// object before any zstd one, so a brotli object is only ever published
/// beside a larger zstd object.
fn with_level_19(
    representations: &mut Vec<ArtifactRepresentation>,
    level_19: &ArtifactRepresentation,
) -> bool {
    let before = representations.len();
    representations.retain(|representation| {
        !is_brotli(representation) || representation.encoded_bytes < level_19.encoded_bytes
    });
    for representation in representations.iter_mut() {
        if representation.encoding == RepresentationEncoding::Zstd {
            *representation = level_19.clone();
        }
    }
    representations.len() != before
}

/// An artifact is packed where its published zstd object is at least a tenth
/// of its decoded bytes. Below that the transfer is over before the client has
/// unpacked, and the plain brotli object is published.
fn packs(zstd_bytes: u64, decoded_bytes: u64) -> bool {
    zstd_bytes.saturating_mul(10) >= decoded_bytes
}

/// Publishes a further artifact that carries one large-window brotli object
/// beside the published artifact's representations, admitted as the
/// re-encode is. A pack or an encode that fails publishes nothing.
async fn brotli_stage(
    request: ReencodeRequest<'_>,
    admit: &impl Fn() -> bool,
    on_stage: &mut impl FnMut(ReencodeStage),
) -> Result<Staged, ReencodeError> {
    let ReencodeRequest {
        state_root,
        catalog_path,
        store,
        query,
        cut,
        fence,
        cancellation,
        brotli: _,
    } = request;
    let mut catalog = SqliteArtifactCatalog::open(catalog_path)?;
    let (encoded_already, replaced): (Vec<_>, Vec<_>) = published_at(&catalog, query, cut)?
        .into_iter()
        .partition(carries_brotli);
    if !encoded_already.is_empty() {
        return Ok(Staged {
            outcome: ReencodeOutcome::AlreadyPublished,
            replaced,
        });
    }
    let Some(source) = brotli_source(&replaced) else {
        return Ok(Staged::nothing(ReencodeOutcome::NothingToReencode));
    };
    let identity = representation(source, RepresentationEncoding::Identity)?;
    let zstd = representation(source, RepresentationEncoding::Zstd)?;
    let decoded = &source.manifest().decoded;

    let work = WorkDirectory::create(
        &snapshot_workspace_root(state_root).join(format!("brotli-{}", Uuid::new_v4().simple())),
    )?;
    let decoded_path = work.path.join("decoded");
    download(store, &identity.object_id, &decoded_path, cancellation).await?;
    let started = Instant::now();
    let packed = if packs(zstd.encoded_bytes, decoded.bytes) {
        on_stage(ReencodeStage::Packing);
        let packed = pack_artifact_controlled(&decoded_path, decoded.bytes, cancellation)
            .map_err(|error| cancelled_or(cancellation, error.into()))?;
        if packed.is_none() {
            tracing::info!(
                target: "calque::preparation",
                artifact = %source.manifest().artifact_id,
                "the packer transforms no column of the artifact, which is encoded as it is"
            );
        }
        packed
    } else {
        tracing::info!(
            target: "calque::preparation",
            artifact = %source.manifest().artifact_id,
            zstd_bytes = zstd.encoded_bytes,
            decoded_bytes = decoded.bytes,
            "the zstd object is under a tenth of the artifact, which is encoded unpacked"
        );
        None
    };
    let pack_ms = started.elapsed().as_millis();
    on_stage(ReencodeStage::BrotliEncoding);
    let started = Instant::now();
    // One byte under the zstd object it is published beside: an encode that
    // is not smaller fails, as a client that names brotli would be given it
    // over the smaller zstd one. The level-19 encode applies the same rule.
    let limit = zstd.encoded_bytes.saturating_sub(1);
    let (encoded, chunks) = match &packed {
        Some(packed) => encode_packed_brotli_large_window_controlled(
            packed,
            decoded.bytes,
            &decoded.sha256,
            limit,
            cancellation,
        ),
        None => encode_brotli_large_window_controlled(
            &decoded_path,
            decoded.bytes,
            &decoded.sha256,
            limit,
            cancellation,
        ),
    }
    .map_err(|error| cancelled_or(cancellation, error.into()))?;
    let encode_ms = started.elapsed().as_millis();
    drop(packed);
    let DecodedArtifactFormat::DirectColumnar {
        chunks: published_chunks,
        ..
    } = &decoded.format;
    if published_chunks.sha256 != chunks {
        return Err(ReencodeError::ChunksDiffer);
    }

    let mut manifest = source.manifest().clone();
    let body = encoded.manifest().packed;
    manifest.artifact_id = ArtifactId::new(format!(
        "{}.{}brotli-{BROTLI_QUALITY}",
        manifest.artifact_id.as_str(),
        if body.is_some() { "packed-" } else { "" }
    ))?;
    manifest.representations.push(encoded.manifest().clone());
    let manifest = ValidatedArtifactManifest::parse(&serde_json::to_vec(&manifest)?)?;
    if cancellation.is_cancelled() {
        return Err(ReencodeError::Cancelled);
    }

    let owner = format!("brotli-{}", Uuid::new_v4().simple());
    let lease = catalog.register_build(&manifest, &owner, now_ms()?, REENCODE_LEASE_MS)?;
    let published = upload_and_publish(
        &mut catalog,
        store,
        &lease,
        &[(encoded.manifest(), encoded.path())],
        fence,
        admit,
        on_stage,
        ReencodeStage::BrotliAdmitting,
    )
    .await;
    if let Err(error) = published {
        abandon(&mut catalog, store, &lease, &owner).await?;
        return match error {
            ReencodeError::Catalog(CatalogError::PublicationRefused(_)) => {
                Ok(Staged::nothing(ReencodeOutcome::Refused))
            }
            error => Err(cancelled_or(cancellation, error)),
        };
    }
    let window_bits = encoded.manifest().brotli.map(|brotli| brotli.window_bits);
    // The benchmark finds both log lines by the text their messages end in,
    // "brotli-large-window artifact published", so that ending must not
    // change.
    match body {
        Some(body) => tracing::info!(
            target: "calque::preparation",
            artifact = %manifest.manifest().artifact_id,
            replaced = %source.manifest().artifact_id,
            encoded_bytes = encoded.manifest().encoded_bytes,
            replaced_bytes = zstd.encoded_bytes,
            body_bytes = body.body_bytes,
            quality = BROTLI_QUALITY,
            window_bits,
            pack_ms = pack_ms as u64,
            encode_ms = encode_ms as u64,
            "packed-brotli-large-window artifact published"
        ),
        None => tracing::info!(
            target: "calque::preparation",
            artifact = %manifest.manifest().artifact_id,
            replaced = %source.manifest().artifact_id,
            encoded_bytes = encoded.manifest().encoded_bytes,
            replaced_bytes = zstd.encoded_bytes,
            quality = BROTLI_QUALITY,
            window_bits,
            encode_ms = encode_ms as u64,
            "brotli-large-window artifact published"
        ),
    }
    drop(encoded);
    drop(work);
    let artifact = manifest.manifest().artifact_id.clone();
    Ok(Staged {
        outcome: ReencodeOutcome::Published { artifact },
        replaced,
    })
}

/// What one run of the background encodes did.
#[derive(Debug)]
pub(crate) struct ReencodeOutcomes {
    /// An error here leaves the brotli artifact served where one was
    /// published, and what it replaced is still retired.
    pub(crate) zstd: Result<ReencodeOutcome, ReencodeError>,
    /// An error here leaves the level-19 re-encode to run from the published
    /// artifact.
    pub(crate) brotli: Result<ReencodeOutcome, ReencodeError>,
}

/// [`reencode_leaving_replaced`], then the retirement of what it replaced.
#[cfg(test)]
pub(crate) async fn reencode_and_publish_brotli(
    request: ReencodeRequest<'_>,
    admit: impl Fn() -> bool,
    mut on_stage: impl FnMut(ReencodeStage),
) -> Result<ReencodeOutcomes, ReencodeError> {
    let (outcomes, replaced) = reencode_leaving_replaced(request, admit, &mut on_stage).await?;
    on_stage(ReencodeStage::Retiring);
    retire_replaced(request.catalog_path, &replaced, request.cancellation).await?;
    Ok(outcomes)
}

/// Publishes the brotli artifact, packed or plain, of the artifact published
/// for `request.query`, then re-encodes it at [`REENCODED_ZSTD_LEVEL`], each
/// only if `admit` holds when the catalog asks, which it does while
/// `request.fence` is held shared. A fence holds that lock exclusively while
/// it retires a generation, so an `admit` that answers whether the generation
/// is still served never lets either artifact into a retired one. It returns
/// the artifacts they replace for the caller to retire last, with
/// [`retire_replaced`], so a plan's pin on one never delays a publication.
pub(crate) async fn reencode_leaving_replaced(
    request: ReencodeRequest<'_>,
    admit: impl Fn() -> bool,
    on_stage: impl FnMut(ReencodeStage),
) -> Result<(ReencodeOutcomes, Vec<ArtifactId>), ReencodeError> {
    let (outcomes, replaced) = encode_stages(request, admit, on_stage).await?;
    Ok((
        outcomes,
        replaced
            .into_iter()
            .map(|manifest| manifest.manifest().artifact_id.clone())
            .collect(),
    ))
}

async fn encode_stages(
    request: ReencodeRequest<'_>,
    admit: impl Fn() -> bool,
    mut on_stage: impl FnMut(ReencodeStage),
) -> Result<(ReencodeOutcomes, Vec<ValidatedArtifactManifest>), ReencodeError> {
    let mut replaced = Vec::new();
    let brotli = if request.brotli.is_some_and(|gate| !gate.admits(request.cut)) {
        Ok(ReencodeOutcome::Deferred)
    } else {
        let staged = brotli_stage(request, &admit, &mut on_stage).await;
        if let Some(gate) = request.brotli {
            gate.brotli_ended();
        }
        match staged {
            Err(ReencodeError::Cancelled) => return Err(ReencodeError::Cancelled),
            Err(error) => Err(error),
            Ok(staged) => {
                replaced = staged.replaced;
                Ok(staged.outcome)
            }
        }
    };
    // A generation that refused one artifact refuses the next.
    let zstd = if matches!(brotli, Ok(ReencodeOutcome::Refused)) {
        Ok(ReencodeOutcome::Refused)
    } else {
        match zstd_stage(request, &admit, &mut on_stage).await {
            Err(ReencodeError::Cancelled) => return Err(ReencodeError::Cancelled),
            Err(error) => Err(error),
            Ok(staged) => {
                for manifest in staged.replaced {
                    let known = replaced.iter().any(|known| {
                        known.manifest().artifact_id == manifest.manifest().artifact_id
                    });
                    if !known {
                        replaced.push(manifest);
                    }
                }
                Ok(staged.outcome)
            }
        }
    };
    Ok((ReencodeOutcomes { zstd, brotli }, replaced))
}

/// The level-19 re-encode alone, without the brotli artifact.
#[cfg(test)]
pub(crate) async fn reencode_published(
    request: ReencodeRequest<'_>,
    admit: impl Fn() -> bool,
    mut on_stage: impl FnMut(ReencodeStage),
) -> Result<ReencodeOutcome, ReencodeError> {
    let staged = zstd_stage(request, &admit, &mut on_stage).await?;
    let replaced: Vec<_> = staged
        .replaced
        .iter()
        .map(|manifest| manifest.manifest().artifact_id.clone())
        .collect();
    on_stage(ReencodeStage::Retiring);
    retire_replaced(request.catalog_path, &replaced, request.cancellation).await?;
    Ok(staged.outcome)
}

/// Uploads each of `objects` and publishes the build `lease` registered if
/// `admit` holds when the catalog asks, under the fence lock held shared.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn upload_and_publish(
    catalog: &mut SqliteArtifactCatalog,
    store: &dyn ManagedBlobStore,
    lease: &BuildLease,
    objects: &[(&ArtifactRepresentation, &Path)],
    fence: &RwLock<()>,
    admit: &impl Fn() -> bool,
    on_stage: &mut impl FnMut(ReencodeStage),
    admitting: ReencodeStage,
) -> Result<PublishOutcome, ReencodeError> {
    catalog.mark_uploading(lease, now_ms()?)?;
    for (representation, path) in objects {
        let metadata = ObjectMetadata::new(
            representation.encoded_bytes,
            representation.encoded_sha256.clone(),
        )?;
        store
            .put_file_if_absent(&representation.object_id, path, &metadata)
            .await?;
    }
    catalog.mark_uploaded(lease, now_ms()?)?;
    on_stage(admitting);
    let _fence = fence.read().await;
    Ok(catalog
        .verify_and_publish_admitted(lease, store, now_ms()?, admit)
        .await?)
}

/// Removes a re-encode that will not be published, and the object only it
/// referenced.
pub(crate) async fn abandon(
    catalog: &mut SqliteArtifactCatalog,
    store: &dyn ManagedBlobStore,
    lease: &BuildLease,
    owner: &str,
) -> Result<(), ReencodeError> {
    let now = now_ms()?;
    let cleanup = catalog.abandon_build(
        lease,
        owner,
        now,
        0,
        CLEANUP_LEASE_MS,
        "re-encode not published",
    )?;
    catalog
        .cleanup_abandoned_build(&cleanup, store, now)
        .await?;
    Ok(())
}

/// Retires each of `replaced` once no plan pins it. The store holds its own
/// copies, so a retirement can wait an hour.
pub(crate) async fn retire_replaced(
    catalog_path: &Path,
    replaced: &[ArtifactId],
    cancellation: &CancellationToken,
) -> Result<(), ReencodeError> {
    let mut catalog = SqliteArtifactCatalog::open(catalog_path)?;
    for artifact in replaced {
        loop {
            let now = now_ms()?;
            match catalog.retire(artifact, now, "replaced by its re-encode") {
                Ok(_) => break,
                Err(CatalogError::ArtifactPinnedByPlan { expires_ms }) => {
                    let wait = u64::try_from(expires_ms.saturating_sub(now)).unwrap_or(0);
                    let wait = Duration::from_millis(wait.max(1)).min(RETIRE_RETRY);
                    tokio::select! {
                        () = cancellation.cancelled() => return Err(ReencodeError::Cancelled),
                        () = tokio::time::sleep(wait) => {}
                    }
                }
                // Retired or quarantined since it was read.
                Err(CatalogError::InvalidTransition { .. }) => break,
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(())
}

pub(crate) async fn download(
    store: &dyn ManagedBlobStore,
    object: &ObjectId,
    path: &Path,
    cancellation: &CancellationToken,
) -> Result<(), ReencodeError> {
    let mut stream = store
        .get(object)
        .await?
        .ok_or_else(|| ReencodeError::MissingObject(object.clone()))?;
    let mut file = File::create(path)?;
    let mut buffer = vec![0_u8; DOWNLOAD_BUFFER_BYTES];
    loop {
        if cancellation.is_cancelled() {
            return Err(ReencodeError::Cancelled);
        }
        let read = stream.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        file.write_all(&buffer[..read])?;
    }
    // Not synced: this encode reads the copy back and hashes it, and nothing
    // reads it after a crash.
    Ok(())
}

pub(crate) fn published_at(
    catalog: &SqliteArtifactCatalog,
    query: &PublishedArtifactQuery,
    cut: &OpaqueCursor,
) -> Result<Vec<ValidatedArtifactManifest>, ReencodeError> {
    Ok(catalog
        .published(query)?
        .into_iter()
        .filter(|manifest| &manifest.manifest().pit.snapshot_cursor == cut)
        .collect())
}

pub(crate) fn representation(
    manifest: &ValidatedArtifactManifest,
    encoding: RepresentationEncoding,
) -> Result<&ArtifactRepresentation, ReencodeError> {
    manifest
        .manifest()
        .representations
        .iter()
        .find(|representation| representation.encoding == encoding)
        .ok_or_else(|| {
            ReencodeError::MissingRepresentation(manifest.manifest().artifact_id.clone(), encoding)
        })
}

fn zstd_level(manifest: &ValidatedArtifactManifest) -> Option<i32> {
    representation(manifest, RepresentationEncoding::Zstd)
        .ok()?
        .zstd
        .as_ref()
        .map(|parameters| parameters.level)
}

/// An encode that fails because it was cancelled reports the cancellation.
pub(crate) fn cancelled_or(
    cancellation: &CancellationToken,
    error: ReencodeError,
) -> ReencodeError {
    if cancellation.is_cancelled() {
        ReencodeError::Cancelled
    } else {
        error
    }
}

pub(crate) fn now_ms() -> Result<i64, ReencodeError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ReencodeError::Clock)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| ReencodeError::Clock)
}

/// A directory removed with everything in it when dropped.
pub(crate) struct WorkDirectory {
    pub(crate) path: PathBuf,
}

impl WorkDirectory {
    pub(crate) fn create(path: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(path)?;
        Ok(Self {
            path: path.to_path_buf(),
        })
    }
}

impl Drop for WorkDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        cell::Cell,
        sync::atomic::{AtomicU64, Ordering},
    };

    use artifact_contract::{BrotliParameters, PackedParameters, PACKED_BODY_VERSION};
    use blob_store::{BlobStore, LocalFilesystemBlobStore};
    use direct_columnar::{
        pack::{pack, unpack},
        schema_hash, ArtifactIdentity, ColumnKind, ColumnSchema, Encoder, EncoderLimits,
        TableSchema, Value, WorkspaceSchema,
    };
    use sha2::{Digest, Sha256};
    use snapshot_builder::SnapshotBuildPlan;
    use snapshot_pipeline::PreparedRepresentations;
    use sync_types::{PlanId, SourceEpoch};

    use super::*;
    use crate::snapshot::{
        published_query_for,
        tests::{prepared_source, retry_manifest},
    };

    pub(crate) struct Fixture {
        pub(crate) directory: tempfile::TempDir,
        store: LocalFilesystemBlobStore,
        pub(crate) query: PublishedArtifactQuery,
        pub(crate) published: ValidatedArtifactManifest,
        decoded: Vec<u8>,
    }

    impl Fixture {
        pub(crate) fn catalog(&self) -> SqliteArtifactCatalog {
            SqliteArtifactCatalog::open(self.directory.path().join("catalog.sqlite3")).unwrap()
        }

        pub(crate) fn request<'a>(
            &'a self,
            catalog_path: &'a Path,
            fence: &'a RwLock<()>,
            cancellation: &'a CancellationToken,
        ) -> ReencodeRequest<'a> {
            ReencodeRequest {
                state_root: self.directory.path(),
                catalog_path,
                store: &self.store,
                query: &self.query,
                cut: &self.published.manifest().pit.snapshot_cursor,
                fence,
                cancellation,
                brotli: None,
            }
        }

        pub(crate) fn reencoded_id(&self) -> ArtifactId {
            ArtifactId::new(format!(
                "{}.zstd-{REENCODED_ZSTD_LEVEL}",
                self.published.manifest().artifact_id.as_str()
            ))
            .unwrap()
        }

        fn brotli_id(&self) -> ArtifactId {
            ArtifactId::new(format!(
                "{}.brotli-{BROTLI_QUALITY}",
                self.published.manifest().artifact_id.as_str()
            ))
            .unwrap()
        }

        pub(crate) fn packed_id(&self) -> ArtifactId {
            ArtifactId::new(format!(
                "{}.packed-brotli-{BROTLI_QUALITY}",
                self.published.manifest().artifact_id.as_str()
            ))
            .unwrap()
        }

        /// The artifact both encodes leave served, from the brotli artifact
        /// `brotli`.
        pub(crate) fn level_19_of(brotli: &ArtifactId) -> ArtifactId {
            ArtifactId::new(format!("{}.zstd-{REENCODED_ZSTD_LEVEL}", brotli.as_str())).unwrap()
        }
    }

    struct Random(u64);

    impl Random {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut value = self.0;
            value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            value ^ (value >> 31)
        }

        fn below(&mut self, bound: usize) -> usize {
            (self.next() % bound as u64) as usize
        }

        fn uuid(&mut self) -> [u8; 16] {
            let mut value = [0; 16];
            value[..8].copy_from_slice(&self.next().to_le_bytes());
            value[8..].copy_from_slice(&(self.next() | 1).to_le_bytes());
            value
        }

        /// Word-like text, which level 19 writes smaller than level 12.
        fn words(&mut self, count: usize) -> String {
            const WORDS: [&str; 12] = [
                "incident", "latency", "deploy", "rollback", "checkout", "timeout", "p95",
                "region", "eu-west", "retry", "upstream", "degraded",
            ];
            (0..count)
                .map(|_| WORDS[self.below(WORDS.len())])
                .collect::<Vec<_>>()
                .join(" ")
        }
    }

    /// A table keyed by its first column, none of its columns nullable.
    fn table(name: &str, columns: &[(&str, ColumnKind)]) -> TableSchema {
        TableSchema {
            name: name.to_owned(),
            primary_key: vec![columns[0].0.to_owned()],
            columns: columns
                .iter()
                .map(|&(name, kind)| ColumnSchema {
                    name: name.to_owned(),
                    kind,
                    nullable: false,
                })
                .collect(),
        }
    }

    /// The v4 artifact the encoder writes for `tables`.
    fn artifact(tables: Vec<(TableSchema, Vec<Vec<Value>>)>) -> Vec<u8> {
        let schema = WorkspaceSchema {
            tables: tables.iter().map(|(table, _)| table.clone()).collect(),
        };
        let mut encoder = Encoder::new(
            ArtifactIdentity {
                source_epoch: "source-epoch-1".to_owned(),
                manifest_version: "manifest-1".to_owned(),
                collection_set_hash: format!("sha256:{}", "1".repeat(64)),
                schema_hash: schema_hash(&schema).unwrap(),
                authorization_scope_version: "scope-1".to_owned(),
                authorization_scope_hash: format!("sha256:{}", "2".repeat(64)),
                cursor: "cursor-1".to_owned(),
            },
            schema,
            EncoderLimits::default(),
        )
        .unwrap();
        for (table, rows) in &tables {
            for row in rows {
                encoder.push_row(&table.name, row).unwrap();
            }
        }
        let mut bytes = Vec::new();
        encoder.finish(&mut bytes).unwrap();
        bytes
    }

    /// The artifact a fixture publishes.
    enum Data {
        /// 1,200 items with a random key, one of 40 owners, a title and a
        /// time, and the owners. Level 19 is about a third of the artifact, so
        /// the rule packs it, and the packed brotli object is the smaller one.
        Ordinary,
        /// 600 log lines under a counting key. Level 19 is under a tenth of
        /// the artifact, so the rule leaves it unpacked, though the packer
        /// would transform its text column.
        Compressible,
        /// 800 rows of a random key and bytes, of which the packer transforms
        /// neither.
        Untransformed,
    }

    impl Data {
        fn artifact(self) -> Vec<u8> {
            match self {
                Self::Ordinary => {
                    const OWNERS: usize = 40;
                    let mut random = Random(7);
                    let owners: Vec<[u8; 16]> = (0..OWNERS).map(|_| random.uuid()).collect();
                    let mut at = 1_760_000_000_000_000_i64;
                    let items = (0..1_200)
                        .map(|_| {
                            at += 1_000 * (1 + random.below(90_000) as i64);
                            let title = 3 + random.below(6);
                            vec![
                                Value::Uuid(random.uuid()),
                                Value::Uuid(owners[random.below(OWNERS)]),
                                Value::Text(random.words(title)),
                                Value::TimestampMicros(at),
                            ]
                        })
                        .collect();
                    let owners = owners
                        .iter()
                        .map(|id| vec![Value::Uuid(*id), Value::Text(random.words(2))])
                        .collect();
                    artifact(vec![
                        (
                            table(
                                "items",
                                &[
                                    ("id", ColumnKind::Uuid),
                                    ("owner", ColumnKind::Uuid),
                                    ("title", ColumnKind::Utf8),
                                    ("at", ColumnKind::Timestamp),
                                ],
                            ),
                            items,
                        ),
                        (
                            table(
                                "owners",
                                &[("id", ColumnKind::Uuid), ("name", ColumnKind::Utf8)],
                            ),
                            owners,
                        ),
                    ])
                }
                Self::Compressible => {
                    let mut random = Random(11);
                    let lines = (0..600)
                        .map(|line| {
                            vec![
                                Value::Int64(line as i64 + 1),
                                Value::Text(format!(
                                    "2026-10-11T08:{:02}:{:02}Z service=checkout region=eu-west \
                                     level=warn msg=\"{}\" attempt={} \
                                     upstream=payments-gateway.internal:8443 status=degraded",
                                    line / 60 % 60,
                                    line % 60,
                                    random.words(3),
                                    random.below(4)
                                )),
                            ]
                        })
                        .collect();
                    artifact(vec![(
                        table(
                            "lines",
                            &[("id", ColumnKind::Int64), ("line", ColumnKind::Utf8)],
                        ),
                        lines,
                    )])
                }
                Self::Untransformed => {
                    // Words, then bytes over two alternating eight-symbol
                    // alphabets, which brotli's context modelling writes
                    // smaller than level 19 does.
                    let mut random = Random(13);
                    let mut state = 0x9e37_79b9_u32;
                    let blobs = (0..800)
                        .map(|row| {
                            let words = 3 + random.below(4);
                            let mut body = random.words(words).into_bytes();
                            let alphabet = if (row / 8) % 2 == 0 { 0x40 } else { 0x60 };
                            for _ in 0..64 {
                                state ^= state << 13;
                                state ^= state >> 17;
                                state ^= state << 5;
                                body.push(alphabet + (state >> 29) as u8);
                            }
                            vec![Value::Uuid(random.uuid()), Value::Bytes(body)]
                        })
                        .collect();
                    artifact(vec![(
                        table(
                            "blobs",
                            &[("id", ColumnKind::Uuid), ("body", ColumnKind::Bytes)],
                        ),
                        blobs,
                    )])
                }
            }
        }
    }

    /// An ordinary artifact published at a publication's own level, its
    /// objects in the store.
    pub(crate) async fn published() -> Fixture {
        published_of(Data::Ordinary).await
    }

    /// One artifact of `data` published at a publication's own level, its
    /// objects in the store.
    async fn published_of(data: Data) -> Fixture {
        let directory = tempfile::tempdir().unwrap();
        let prepared = prepared_source(SourceEpoch::new("reencode-epoch").unwrap());
        let plan = SnapshotBuildPlan::from_registry(&prepared.registry, &prepared.scope).unwrap();
        let decoded = data.artifact();
        let decoded_path = directory.path().join("decoded");
        std::fs::write(&decoded_path, &decoded).unwrap();
        let digest = format!("{:x}", Sha256::digest(&decoded));
        let representations = PreparedRepresentations::prepare_controlled(
            &decoded_path,
            decoded.len() as u64,
            &digest,
            decoded.len() as u64 + 1024 * 1024,
            &CancellationToken::new(),
        )
        .unwrap();
        let artifact = ArtifactId::new("local-columnar-reencode").unwrap();
        let mut value =
            serde_json::to_value(retry_manifest(&decoded, &artifact, &prepared, &plan).manifest())
                .unwrap();
        value["representations"] = serde_json::to_value(representations.manifests()).unwrap();
        value["decoded"]["chunks"] =
            serde_json::to_value(representations.decoded_chunks()).unwrap();
        let published =
            ValidatedArtifactManifest::parse(&serde_json::to_vec(&value).unwrap()).unwrap();
        let store =
            LocalFilesystemBlobStore::open(directory.path().join("objects"), 64 * 1024 * 1024)
                .unwrap();
        let mut catalog =
            SqliteArtifactCatalog::open(directory.path().join("catalog.sqlite3")).unwrap();
        let lease = catalog
            .register_build(&published, "builder", now_ms().unwrap(), 60_000)
            .unwrap();
        catalog.mark_uploading(&lease, now_ms().unwrap()).unwrap();
        for entry in representations.entries() {
            let representation = entry.manifest();
            let metadata = ObjectMetadata::new(
                representation.encoded_bytes,
                representation.encoded_sha256.clone(),
            )
            .unwrap();
            store
                .put_file_if_absent(&representation.object_id, entry.path(), &metadata)
                .await
                .unwrap();
        }
        catalog.mark_uploaded(&lease, now_ms().unwrap()).unwrap();
        catalog
            .verify_and_publish(&lease, &store, now_ms().unwrap())
            .await
            .unwrap();
        let query = published_query_for(&prepared).unwrap();
        assert_eq!(
            catalog.published(&query).unwrap(),
            std::slice::from_ref(&published)
        );
        Fixture {
            directory,
            store,
            query,
            published,
            decoded,
        }
    }

    /// The manifest less its id and its zstd representation.
    fn shared_fields(manifest: &ValidatedArtifactManifest) -> serde_json::Value {
        let mut value = serde_json::to_value(manifest.manifest()).unwrap();
        value.as_object_mut().unwrap().remove("artifactId");
        value["representations"]
            .as_array_mut()
            .unwrap()
            .retain(|representation| representation["encoding"] != "zstd");
        value
    }

    async fn object_bytes(store: &LocalFilesystemBlobStore, object: &ObjectId) -> Vec<u8> {
        let mut bytes = Vec::new();
        store
            .get(object)
            .await
            .unwrap()
            .unwrap()
            .read_to_end(&mut bytes)
            .await
            .unwrap();
        bytes
    }

    #[tokio::test]
    async fn the_reencode_replaces_the_published_artifact_with_a_smaller_one() {
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        let outcome = reencode_published(
            fixture.request(&catalog_path, &fence, &cancellation),
            || true,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(
            outcome,
            ReencodeOutcome::Published {
                artifact: fixture.reencoded_id()
            }
        );

        let catalog = fixture.catalog();
        let [reencoded] = <[_; 1]>::try_from(catalog.published(&fixture.query).unwrap()).unwrap();
        assert_eq!(reencoded.manifest().artifact_id, fixture.reencoded_id());
        assert_eq!(shared_fields(&reencoded), shared_fields(&fixture.published));
        let before = representation(&fixture.published, RepresentationEncoding::Zstd).unwrap();
        let after = representation(&reencoded, RepresentationEncoding::Zstd).unwrap();
        assert_eq!(
            after.zstd.as_ref().unwrap().level,
            REENCODED_ZSTD_LEVEL,
            "the level the manifest records"
        );
        assert!(after.encoded_bytes < before.encoded_bytes);
        let bytes = object_bytes(&fixture.store, &after.object_id).await;
        assert_eq!(bytes.len() as u64, after.encoded_bytes);
        assert_eq!(
            format!("{:x}", Sha256::digest(&bytes)),
            after.encoded_sha256
        );
        let decoded = zstd_decode(&bytes);
        assert!(
            decoded == fixture.decoded,
            "the level-19 object decodes to the published bytes"
        );
        reencoded.verify_decoded_bytes(&decoded).unwrap();
        assert_eq!(
            catalog
                .state(&fixture.published.manifest().artifact_id)
                .unwrap(),
            Some(artifact_catalog::ArtifactState::Retired)
        );
        // A second run finds the work done.
        let again = reencode_published(
            fixture.request(&catalog_path, &fence, &cancellation),
            || true,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(again, ReencodeOutcome::AlreadyPublished);
    }

    /// A fence that retires the generation between the upload and the
    /// publication leaves the re-encode unpublished and ungrantable, and the
    /// catalog asks `admit` while the fence lock is held shared, so no fence
    /// can move between the answer and the publication.
    #[tokio::test]
    async fn a_fence_during_the_reencode_keeps_it_out_of_the_retired_generation() {
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        let served = AtomicU64::new(1);
        let asked_under_fence = Cell::new(None);
        let outcome = reencode_published(
            fixture.request(&catalog_path, &fence, &cancellation),
            || {
                asked_under_fence.set(Some(fence.try_write().is_err()));
                served.load(Ordering::SeqCst) == 1
            },
            |stage| {
                if stage == ReencodeStage::Admitting {
                    let _fence = fence.try_write().expect("nothing else holds the fence");
                    served.store(2, Ordering::SeqCst);
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(outcome, ReencodeOutcome::Refused);
        assert_eq!(asked_under_fence.get(), Some(true));

        let mut catalog = fixture.catalog();
        assert_eq!(
            catalog.published(&fixture.query).unwrap(),
            std::slice::from_ref(&fixture.published)
        );
        assert_ne!(
            catalog.state(&fixture.reencoded_id()).unwrap(),
            Some(artifact_catalog::ArtifactState::Published)
        );
        let now = now_ms().unwrap();
        assert!(catalog
            .pin_published_for_plan(
                &PlanId::new("plan-of-the-retired-generation").unwrap(),
                &[fixture.reencoded_id()],
                now + 60_000,
                now,
            )
            .is_err());
    }

    #[tokio::test]
    async fn a_cancelled_reencode_registers_nothing() {
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        let outcome = reencode_published(
            fixture.request(&catalog_path, &fence, &cancellation),
            || true,
            |stage| {
                if stage == ReencodeStage::Encoding {
                    cancellation.cancel();
                }
            },
        )
        .await;
        assert!(
            matches!(outcome, Err(ReencodeError::Cancelled)),
            "{outcome:?}"
        );
        let catalog = fixture.catalog();
        assert_eq!(catalog.state(&fixture.reencoded_id()).unwrap(), None);
        assert_eq!(
            catalog.published(&fixture.query).unwrap(),
            std::slice::from_ref(&fixture.published)
        );
    }

    /// A plan made before the swap still downloads the level-12 object and
    /// verifies it while its pin lasts; the level-12 artifact is retired once
    /// the pin expires, and its object stays where the plan found it.
    #[tokio::test]
    async fn a_plan_made_before_the_swap_keeps_its_object_until_its_pin_expires() {
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        let replaced = fixture.published.manifest().artifact_id.clone();
        let pin_for = |lasts_ms: i64| {
            let now = now_ms().unwrap();
            fixture
                .catalog()
                .pin_published_for_plan(
                    &PlanId::new("plan-before-the-swap").unwrap(),
                    std::slice::from_ref(&replaced),
                    now + lasts_ms,
                    now,
                )
                .unwrap();
            now + lasts_ms
        };
        let mut pin_expires = pin_for(600_000);
        let level_12 = representation(&fixture.published, RepresentationEncoding::Zstd)
            .unwrap()
            .clone();

        let reencode = reencode_published(
            fixture.request(&catalog_path, &fence, &cancellation),
            || true,
            |stage| {
                // Counted from here, so a slow encode cannot outlast the pin.
                if stage == ReencodeStage::Retiring {
                    pin_expires = pin_for(1_500);
                }
            },
        );
        let pinned = async {
            let catalog = fixture.catalog();
            while catalog.state(&fixture.reencoded_id()).unwrap()
                != Some(artifact_catalog::ArtifactState::Published)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let bytes = object_bytes(&fixture.store, &level_12.object_id).await;
            assert_eq!(
                format!("{:x}", Sha256::digest(&bytes)),
                level_12.encoded_sha256
            );
            let decoded = zstd_decode(&bytes);
            assert!(decoded == fixture.decoded);
            fixture.published.verify_decoded_bytes(&decoded).unwrap();
        };
        let (outcome, ()) = tokio::join!(reencode, pinned);
        assert_eq!(
            outcome.unwrap(),
            ReencodeOutcome::Published {
                artifact: fixture.reencoded_id()
            }
        );
        assert!(
            now_ms().unwrap() >= pin_expires,
            "retired while a plan pins it"
        );
        assert_eq!(
            fixture.catalog().state(&replaced).unwrap(),
            Some(artifact_catalog::ArtifactState::Retired)
        );
        assert!(fixture
            .store
            .head(&level_12.object_id)
            .await
            .unwrap()
            .is_some());
    }

    fn zstd_decode(bytes: &[u8]) -> Vec<u8> {
        zstd::stream::decode_all(bytes).unwrap()
    }

    fn brotli_decode(bytes: &[u8]) -> Vec<u8> {
        let mut decoded = Vec::new();
        std::io::Read::read_to_end(
            &mut brotli::Decompressor::new(bytes, 64 * 1024),
            &mut decoded,
        )
        .unwrap();
        decoded
    }

    fn published_ids(fixture: &Fixture) -> Vec<ArtifactId> {
        fixture
            .catalog()
            .published(&fixture.query)
            .unwrap()
            .iter()
            .map(|manifest| manifest.manifest().artifact_id.clone())
            .collect()
    }

    /// The work directories a brotli stage left behind.
    fn brotli_work_directories(fixture: &Fixture) -> usize {
        std::fs::read_dir(snapshot_workspace_root(fixture.directory.path()))
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .filter(|entry| entry.file_name().to_string_lossy().starts_with("brotli-"))
                    .count()
            })
            .unwrap_or(0)
    }

    /// What both encodes left of one artifact of `data`.
    struct Encoded {
        fixture: Fixture,
        stages: Vec<ReencodeStage>,
        /// The brotli artifact, retired once the level-19 one replaced it.
        brotli: ValidatedArtifactManifest,
        /// The one artifact still published.
        served: ValidatedArtifactManifest,
        /// The representation the brotli artifact adds to the published
        /// one's, and that object's bytes.
        added: ArtifactRepresentation,
        object: Vec<u8>,
        /// The published artifact's zstd object's.
        zstd_bytes: u64,
    }

    /// Runs both encodes over one artifact of `data` and checks what every
    /// brotli artifact has in common: its manifest is the published one under
    /// another id with one representation more, that object is smaller than
    /// the published zstd one and is in the store, the level-19 artifact is
    /// the brotli one with its zstd object re-encoded and is the only one left
    /// published, and a second run finds nothing to do.
    async fn encode_both(data: Data) -> Encoded {
        let fixture = published_of(data).await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        let mut stages = Vec::new();
        let outcomes = reencode_and_publish_brotli(
            fixture.request(&catalog_path, &fence, &cancellation),
            || true,
            |stage| stages.push(stage),
        )
        .await
        .unwrap();
        let Ok(ReencodeOutcome::Published {
            artifact: brotli_id,
        }) = &outcomes.brotli
        else {
            panic!("{:?}", outcomes.brotli);
        };
        let served_id = Fixture::level_19_of(brotli_id);
        assert_eq!(
            outcomes.zstd.unwrap(),
            ReencodeOutcome::Published {
                artifact: served_id.clone()
            }
        );

        let catalog = fixture.catalog();
        let [served] = <[_; 1]>::try_from(catalog.published(&fixture.query).unwrap()).unwrap();
        assert_eq!(served.manifest().artifact_id, served_id);
        for retired in [
            fixture.published.manifest().artifact_id.clone(),
            brotli_id.clone(),
        ] {
            assert_eq!(
                catalog.state(&retired).unwrap(),
                Some(artifact_catalog::ArtifactState::Retired)
            );
        }
        let without_id = |manifest: &ValidatedArtifactManifest| {
            let mut value = serde_json::to_value(manifest.manifest()).unwrap();
            value.as_object_mut().unwrap().remove("artifactId");
            value
        };
        // The published manifest with another id and one more representation.
        let brotli = catalog.manifest(brotli_id).unwrap().unwrap();
        let mut joined = without_id(&brotli);
        joined["representations"]
            .as_array_mut()
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(joined, without_id(&fixture.published));
        // The brotli manifest with its zstd object re-encoded at level 19.
        let mut level_19 = brotli.manifest().clone();
        let level_19_zstd = representation(&served, RepresentationEncoding::Zstd)
            .unwrap()
            .clone();
        for entry in &mut level_19.representations {
            if entry.encoding == RepresentationEncoding::Zstd {
                *entry = level_19_zstd.clone();
            }
        }
        let level_19 =
            ValidatedArtifactManifest::parse(&serde_json::to_vec(&level_19).unwrap()).unwrap();
        assert_eq!(without_id(&served), without_id(&level_19));
        assert_eq!(zstd_level(&served), Some(REENCODED_ZSTD_LEVEL));

        let added = brotli.manifest().representations.last().unwrap().clone();
        let zstd_bytes = representation(&fixture.published, RepresentationEncoding::Zstd)
            .unwrap()
            .encoded_bytes;
        assert!(added.encoded_bytes < zstd_bytes);
        let object = object_bytes(&fixture.store, &added.object_id).await;
        assert_eq!(object.len() as u64, added.encoded_bytes);
        assert_eq!(
            format!("{:x}", Sha256::digest(&object)),
            added.encoded_sha256
        );
        for representation in &served.manifest().representations {
            assert!(fixture
                .store
                .head(&representation.object_id)
                .await
                .unwrap()
                .is_some());
        }
        assert_eq!(brotli_work_directories(&fixture), 0);

        let again = reencode_and_publish_brotli(
            fixture.request(&catalog_path, &fence, &cancellation),
            || true,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(again.zstd.unwrap(), ReencodeOutcome::AlreadyPublished);
        assert!(matches!(
            again.brotli,
            Ok(ReencodeOutcome::AlreadyPublished)
        ));
        assert_eq!(published_ids(&fixture), [served_id]);
        Encoded {
            fixture,
            stages,
            brotli,
            served,
            added,
            object,
            zstd_bytes,
        }
    }

    /// An ordinary artifact's brotli artifact carries the packer's body as one
    /// brotli stream, and that body restores the artifact.
    #[tokio::test]
    async fn the_packed_artifact_joins_the_published_one_and_level_19_replaces_both() {
        let Encoded {
            fixture,
            stages,
            brotli,
            served,
            added,
            object,
            zstd_bytes,
        } = encode_both(Data::Ordinary).await;
        assert_eq!(fixture.decoded.len(), 99_518);
        assert!(zstd_bytes * 10 >= 99_518, "the rule packs this artifact");
        assert_eq!(
            stages,
            [
                ReencodeStage::Packing,
                ReencodeStage::BrotliEncoding,
                ReencodeStage::BrotliAdmitting,
                ReencodeStage::Encoding,
                ReencodeStage::Admitting,
                ReencodeStage::Retiring,
            ]
        );
        assert_eq!(brotli.manifest().artifact_id, fixture.packed_id());
        assert_eq!(fixture.catalog().state(&fixture.brotli_id()).unwrap(), None);
        assert_eq!(
            added.encoding,
            RepresentationEncoding::PackedBrotliLargeWindow
        );
        assert_eq!(
            added.brotli,
            Some(BrotliParameters {
                quality: BROTLI_QUALITY,
                window_bits: 17
            })
        );
        assert_eq!(
            added.packed,
            Some(PackedParameters {
                version: PACKED_BODY_VERSION,
                body_bytes: 82_818
            })
        );

        let body = brotli_decode(&object);
        assert!(
            body == pack(&fixture.decoded).unwrap().body,
            "the packed object decodes to the packer's body"
        );
        let restored = unpack(&body, fixture.decoded.len() as u64).unwrap();
        assert!(
            restored == fixture.decoded,
            "the body restores the published bytes"
        );
        served.verify_decoded_bytes(&restored).unwrap();
    }

    /// An artifact whose zstd object is under a tenth of it is not packed,
    /// though the packer would shorten it, and its brotli artifact carries the
    /// plain brotli object.
    #[tokio::test]
    async fn an_artifact_that_compresses_under_a_tenth_is_published_unpacked() {
        let Encoded {
            fixture,
            stages,
            brotli,
            served,
            added,
            object,
            zstd_bytes,
        } = encode_both(Data::Compressible).await;
        assert!(
            zstd_bytes * 10 < fixture.decoded.len() as u64,
            "the rule leaves this artifact unpacked"
        );
        assert!(
            !pack(&fixture.decoded).unwrap().stored,
            "and the packer would have packed it"
        );
        assert_eq!(
            stages,
            [
                ReencodeStage::BrotliEncoding,
                ReencodeStage::BrotliAdmitting,
                ReencodeStage::Encoding,
                ReencodeStage::Admitting,
                ReencodeStage::Retiring,
            ]
        );
        assert_eq!(brotli.manifest().artifact_id, fixture.brotli_id());
        assert_eq!(fixture.catalog().state(&fixture.packed_id()).unwrap(), None);
        assert_eq!(added.encoding, RepresentationEncoding::BrotliLargeWindow);
        assert_eq!(
            added.brotli,
            Some(BrotliParameters {
                quality: BROTLI_QUALITY,
                window_bits: 17
            })
        );
        assert_eq!(added.packed, None);
        let decoded = brotli_decode(&object);
        assert!(
            decoded == fixture.decoded,
            "the brotli object decodes to the published bytes"
        );
        served.verify_decoded_bytes(&decoded).unwrap();
    }

    /// The rule packs this artifact and the packer transforms no column of
    /// it, so the run packs, finds nothing shorter, and publishes the plain
    /// object with the one encode.
    #[tokio::test]
    async fn an_artifact_the_packer_does_not_shorten_is_published_unpacked() {
        let Encoded {
            fixture,
            stages,
            brotli,
            served: _,
            added,
            object,
            zstd_bytes,
        } = encode_both(Data::Untransformed).await;
        assert!(
            zstd_bytes * 10 >= fixture.decoded.len() as u64,
            "the rule packs this artifact"
        );
        assert!(
            pack(&fixture.decoded).unwrap().stored,
            "and the packer leaves it as it is"
        );
        assert_eq!(
            stages,
            [
                ReencodeStage::Packing,
                ReencodeStage::BrotliEncoding,
                ReencodeStage::BrotliAdmitting,
                ReencodeStage::Encoding,
                ReencodeStage::Admitting,
                ReencodeStage::Retiring,
            ]
        );
        assert_eq!(brotli.manifest().artifact_id, fixture.brotli_id());
        assert_eq!(fixture.catalog().state(&fixture.packed_id()).unwrap(), None);
        assert_eq!(added.encoding, RepresentationEncoding::BrotliLargeWindow);
        assert_eq!(added.packed, None);
        assert!(brotli_decode(&object) == fixture.decoded);
    }

    /// The rule packs from a tenth up, and a product past `u64` still
    /// compares as one.
    #[test]
    fn an_artifact_is_packed_where_its_zstd_object_is_a_tenth_of_it_or_more() {
        for (zstd_bytes, decoded_bytes, packed) in [
            (10, 100, true),
            (9, 100, false),
            (99, 990, true),
            (99, 991, false),
            (100, 999, true),
            (0, 1, false),
            (1, 10, true),
            (1, 11, false),
            (u64::MAX, u64::MAX, true),
            (u64::MAX / 10, u64::MAX, false),
            (u64::MAX / 10 + 1, u64::MAX, true),
        ] {
            assert_eq!(
                packs(zstd_bytes, decoded_bytes),
                packed,
                "{zstd_bytes} of {decoded_bytes}"
            );
        }
    }

    /// The level-19 manifest keeps a brotli object only where it is smaller
    /// than the level-19 zstd one, which takes the level-12 one's place.
    #[tokio::test]
    async fn the_level_19_artifact_drops_a_brotli_object_no_smaller_than_its_own() {
        let fixture = published().await;
        let zstd = representation(&fixture.published, RepresentationEncoding::Zstd)
            .unwrap()
            .clone();
        for encoding in [
            RepresentationEncoding::BrotliLargeWindow,
            RepresentationEncoding::PackedBrotliLargeWindow,
        ] {
            let mut brotli = zstd.clone();
            brotli.encoding = encoding;
            brotli.encoded_bytes = 1_000;
            for (level_19_bytes, kept) in [(1_001, true), (1_000, false), (999, false)] {
                let mut representations = fixture.published.manifest().representations.clone();
                representations.push(brotli.clone());
                let mut level_19 = zstd.clone();
                level_19.encoded_bytes = level_19_bytes;
                assert_eq!(
                    with_level_19(&mut representations, &level_19),
                    !kept,
                    "{level_19_bytes}"
                );
                assert_eq!(
                    representations
                        .iter()
                        .any(|entry| entry.encoding == encoding),
                    kept,
                    "{level_19_bytes}"
                );
                let zstd_entries: Vec<_> = representations
                    .iter()
                    .filter(|entry| entry.encoding == RepresentationEncoding::Zstd)
                    .collect();
                assert_eq!(zstd_entries, [&level_19]);
            }
        }
    }

    /// A level-19 encode that fails after the brotli artifact is published
    /// leaves that artifact served and still retires the level-12 one it
    /// replaced.
    #[tokio::test]
    async fn a_failed_level_19_encode_still_retires_what_the_brotli_artifact_replaced() {
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        let objects = fixture.directory.path().join("objects");
        let outcomes = reencode_and_publish_brotli(
            fixture.request(&catalog_path, &fence, &cancellation),
            || true,
            |stage| {
                // Once the brotli artifact is published, the decoded object
                // the level-19 manifest names goes, so its publication fails.
                if stage == ReencodeStage::Admitting {
                    assert_eq!(remove_files_holding(&objects, &fixture.decoded), 1);
                }
            },
        )
        .await
        .unwrap();
        assert!(outcomes.zstd.is_err(), "{:?}", outcomes.zstd);
        assert_eq!(
            outcomes.brotli.unwrap(),
            ReencodeOutcome::Published {
                artifact: fixture.packed_id()
            }
        );
        assert_eq!(published_ids(&fixture), [fixture.packed_id()]);
        assert_eq!(
            fixture
                .catalog()
                .state(&fixture.published.manifest().artifact_id)
                .unwrap(),
            Some(artifact_catalog::ArtifactState::Retired)
        );
    }

    /// Removes every file under `directory` whose bytes are `bytes`, and
    /// returns how many it removed.
    fn remove_files_holding(directory: &Path, bytes: &[u8]) -> usize {
        let mut removed = 0;
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                removed += remove_files_holding(&path, bytes);
            } else if std::fs::read(&path).unwrap() == bytes {
                std::fs::remove_file(&path).unwrap();
                removed += 1;
            }
        }
        removed
    }

    /// The packed artifact is admitted under the same rule as the level-19 and
    /// plain brotli ones: asked under the fence lock held shared, and only into
    /// the generation still served. The level-19 encode that would follow it
    /// does not start.
    #[tokio::test]
    async fn a_fence_during_the_brotli_encode_keeps_it_out_of_the_retired_generation() {
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        let served = AtomicU64::new(1);
        let asked_under_fence = Cell::new(None);
        let mut stages = Vec::new();
        let outcomes = reencode_and_publish_brotli(
            fixture.request(&catalog_path, &fence, &cancellation),
            || {
                asked_under_fence.set(Some(fence.try_write().is_err()));
                served.load(Ordering::SeqCst) == 1
            },
            |stage| {
                stages.push(stage);
                if stage == ReencodeStage::BrotliAdmitting {
                    let _fence = fence.try_write().expect("nothing else holds the fence");
                    served.store(2, Ordering::SeqCst);
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(outcomes.zstd.unwrap(), ReencodeOutcome::Refused);
        assert!(matches!(outcomes.brotli, Ok(ReencodeOutcome::Refused)));
        assert_eq!(
            stages,
            [
                ReencodeStage::Packing,
                ReencodeStage::BrotliEncoding,
                ReencodeStage::BrotliAdmitting,
                ReencodeStage::Retiring,
            ]
        );
        assert_eq!(asked_under_fence.get(), Some(true));
        let level_12 = fixture.published.manifest().artifact_id.clone();
        assert_eq!(published_ids(&fixture), std::slice::from_ref(&level_12));
        let mut catalog = fixture.catalog();
        // The refused build is abandoned, and its registration removed.
        for id in [
            fixture.packed_id(),
            fixture.brotli_id(),
            fixture.reencoded_id(),
        ] {
            assert_eq!(catalog.state(&id).unwrap(), None, "{id}");
        }
        let now = now_ms().unwrap();
        assert!(catalog
            .pin_published_for_plan(
                &PlanId::new("plan-of-the-retired-generation").unwrap(),
                &[fixture.packed_id()],
                now + 60_000,
                now,
            )
            .is_err());
        // The abandoned build's cleanup leaves the objects the published
        // artifact still names.
        let level_12 = catalog.manifest(&level_12).unwrap().unwrap();
        for representation in &level_12.manifest().representations {
            assert!(fixture
                .store
                .head(&representation.object_id)
                .await
                .unwrap()
                .is_some());
        }
    }

    /// What a cancelled brotli stage leaves: the level-12 artifact published,
    /// neither brotli artifact nor a level-19 one registered, and no work
    /// directory.
    fn assert_no_brotli_artifact(fixture: &Fixture) {
        let catalog = fixture.catalog();
        for id in [
            fixture.packed_id(),
            fixture.brotli_id(),
            fixture.reencoded_id(),
        ] {
            assert_eq!(catalog.state(&id).unwrap(), None, "{id}");
        }
        assert_eq!(
            published_ids(fixture),
            [fixture.published.manifest().artifact_id.clone()]
        );
        assert_eq!(brotli_work_directories(fixture), 0);
    }

    /// A fence cancels the running re-encode through [`Reencoder::cancel`]
    /// (`LocalBackend::fence_generation`). One that lands as the pack starts
    /// ends the run in the pack: the encode never starts, nothing is
    /// registered, and the work directory is gone.
    #[tokio::test]
    async fn a_fence_s_cancel_ends_the_pack_and_registers_nothing() {
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let reencoder = Reencoder::new(ReencodeConfig {
            state_root: fixture.directory.path().to_path_buf(),
            catalog_path: catalog_path.clone(),
            cancellation: CancellationToken::new(),
        });
        let cancellation = reencoder.replace();
        let mut stages = Vec::new();
        let result = reencode_and_publish_brotli(
            fixture.request(&catalog_path, &fence, &cancellation),
            || true,
            |stage| {
                stages.push(stage);
                if stage == ReencodeStage::Packing {
                    reencoder.cancel();
                }
            },
        )
        .await;
        assert!(
            matches!(result, Err(ReencodeError::Cancelled)),
            "{result:?}"
        );
        assert_eq!(stages, [ReencodeStage::Packing]);
        assert_no_brotli_artifact(&fixture);
    }

    /// The next publication's re-encode cancels the one still running, as a
    /// fence does, and its own token is live.
    #[test]
    fn a_new_re_encode_cancels_the_one_before_it() {
        let process = CancellationToken::new();
        let reencoder = Reencoder::new(ReencodeConfig {
            state_root: PathBuf::new(),
            catalog_path: PathBuf::new(),
            cancellation: process.clone(),
        });
        let first = reencoder.replace();
        assert!(!first.is_cancelled());
        let second = reencoder.replace();
        assert!(first.is_cancelled());
        assert!(!second.is_cancelled());
        reencoder.cancel();
        assert!(second.is_cancelled());
        assert!(!process.is_cancelled());
        let third = reencoder.replace();
        assert!(!third.is_cancelled());
        process.cancel();
        assert!(third.is_cancelled());
    }

    #[tokio::test]
    async fn a_cancel_during_the_brotli_encode_registers_nothing_and_leaves_no_work() {
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        let mut stages = Vec::new();
        let result = reencode_and_publish_brotli(
            fixture.request(&catalog_path, &fence, &cancellation),
            || true,
            |stage| {
                stages.push(stage);
                if stage == ReencodeStage::BrotliEncoding {
                    cancellation.cancel();
                }
            },
        )
        .await;
        assert!(matches!(result, Err(ReencodeError::Cancelled)));
        // The pack finished, and its body went with the work directory.
        assert_eq!(
            stages,
            [ReencodeStage::Packing, ReencodeStage::BrotliEncoding]
        );
        assert_no_brotli_artifact(&fixture);
    }

    /// A re-cut's re-encode whose brotli encode would not end before the next
    /// re-cut publishes level 19 and leaves the brotli one for later; once it
    /// would, the next run adds it to the level-19 artifact.
    #[tokio::test]
    async fn a_brotli_encode_left_for_later_is_published_by_the_next_run() {
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        let cut = &fixture.published.manifest().pit.snapshot_cursor;
        let schedule = BrotliSchedule::default();
        schedule.project(false);
        let gate = BrotliGate::new(&schedule);
        let outcomes = reencode_and_publish_brotli(
            ReencodeRequest {
                brotli: Some(&gate),
                ..fixture.request(&catalog_path, &fence, &cancellation)
            },
            || true,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(
            outcomes.zstd.unwrap(),
            ReencodeOutcome::Published {
                artifact: fixture.reencoded_id()
            }
        );
        assert!(matches!(outcomes.brotli, Ok(ReencodeOutcome::Deferred)));
        assert_eq!(published_ids(&fixture), [fixture.reencoded_id()]);
        assert_eq!(brotli_work_directories(&fixture), 0);
        gate.ended(false, false);
        assert_eq!(schedule.estimate(), None);
        assert!(schedule.take_deferred(cut));
        assert!(!schedule.take_deferred(cut), "taken once");

        schedule.project(true);
        let gate = BrotliGate::new(&schedule);
        let outcomes = reencode_and_publish_brotli(
            ReencodeRequest {
                brotli: Some(&gate),
                ..fixture.request(&catalog_path, &fence, &cancellation)
            },
            || true,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(outcomes.zstd.unwrap(), ReencodeOutcome::AlreadyPublished);
        let packed = ArtifactId::new(format!(
            "{}.packed-brotli-{BROTLI_QUALITY}",
            fixture.reencoded_id().as_str()
        ))
        .unwrap();
        assert_eq!(
            outcomes.brotli.unwrap(),
            ReencodeOutcome::Published {
                artifact: packed.clone()
            }
        );
        assert_eq!(published_ids(&fixture), [packed]);
        gate.ended(true, false);
        assert!(schedule.estimate().is_some());
        assert!(!schedule.take_deferred(cut));
    }

    /// A gate decides once, when its first brotli encode would start. A
    /// published encode sets the estimate to what it took, and a cancelled one
    /// only raises it.
    #[test]
    fn a_brotli_gate_decides_once_and_a_cancel_only_raises_the_estimate() {
        let cut = OpaqueCursor::parse("cut").unwrap();
        let schedule = BrotliSchedule::default();
        *schedule.estimate.lock().unwrap() = Some(Duration::from_secs(60));
        let gate = BrotliGate::new(&schedule);
        assert!(gate.admits(&cut));
        schedule.project(false);
        assert!(gate.admits(&cut), "decided at the first encode");
        gate.ended(false, true);
        assert_eq!(schedule.estimate(), Some(Duration::from_secs(60)));
        gate.ended(true, false);
        assert!(schedule.estimate() < Some(Duration::from_secs(60)));
        let deferring = BrotliGate::new(&schedule);
        assert!(!deferring.admits(&cut));
        schedule.project(true);
        assert!(!deferring.admits(&cut), "decided at the first encode");
        let before = schedule.estimate();
        deferring.ended(true, true);
        assert_eq!(schedule.estimate(), before, "nothing ran");
        let newer = OpaqueCursor::parse("newer").unwrap();
        assert!(!schedule.take_deferred(&newer), "a newer cut forgets it");
        assert!(!schedule.take_deferred(&cut));
    }

    /// A re-cut's brotli estimate ends with its brotli publication: the
    /// level-19 encode that follows it does not count.
    #[tokio::test]
    async fn a_brotli_estimate_leaves_out_the_level_19_encode_after_it() {
        const LEVEL_19_HELD: Duration = Duration::from_millis(300);
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        let schedule = BrotliSchedule::default();
        let gate = BrotliGate::new(&schedule);
        let started = Instant::now();
        let outcomes = reencode_and_publish_brotli(
            ReencodeRequest {
                brotli: Some(&gate),
                ..fixture.request(&catalog_path, &fence, &cancellation)
            },
            || true,
            |stage| {
                if stage == ReencodeStage::Encoding {
                    std::thread::sleep(LEVEL_19_HELD);
                }
            },
        )
        .await
        .unwrap();
        gate.ended(true, false);
        let took = started.elapsed();
        assert!(matches!(
            outcomes.brotli,
            Ok(ReencodeOutcome::Published { .. })
        ));
        assert!(matches!(
            outcomes.zstd,
            Ok(ReencodeOutcome::Published { .. })
        ));
        let estimate = schedule.estimate().unwrap();
        assert!(estimate + LEVEL_19_HELD <= took, "{estimate:?} of {took:?}");
    }

    /// A plan made before the swap pins the level-12 artifact for as long as
    /// the plan lives. The brotli artifact, published first, does not wait for
    /// it.
    #[tokio::test]
    async fn a_pin_on_the_level_12_artifact_does_not_hold_back_the_brotli_one() {
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        let level_12 = fixture.published.manifest().artifact_id.clone();
        let now = now_ms().unwrap();
        fixture
            .catalog()
            .pin_published_for_plan(
                &PlanId::new("plan-made-before-the-swap").unwrap(),
                std::slice::from_ref(&level_12),
                now + 600_000,
                now,
            )
            .unwrap();
        let run = reencode_and_publish_brotli(
            fixture.request(&catalog_path, &fence, &cancellation),
            || true,
            |_| {},
        );
        let watch = async {
            let catalog = fixture.catalog();
            let deadline = Instant::now() + Duration::from_secs(120);
            let published = loop {
                if catalog.state(&fixture.packed_id()).unwrap()
                    == Some(artifact_catalog::ArtifactState::Published)
                {
                    break true;
                }
                if Instant::now() > deadline {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            };
            let pinned = catalog.state(&level_12).unwrap();
            cancellation.cancel();
            (published, pinned)
        };
        let (outcome, (published, pinned)) = tokio::join!(run, watch);
        assert!(
            published,
            "the brotli artifact waited on the level-12 artifact's pin"
        );
        assert_eq!(pinned, Some(artifact_catalog::ArtifactState::Published));
        assert!(matches!(outcome, Err(ReencodeError::Cancelled)));
    }

    /// Brotli is added to the published artifact, or to the level-19 one where
    /// that came first, and never to a signed one.
    #[tokio::test]
    async fn brotli_is_added_to_an_unsigned_artifact_the_level_19_one_first() {
        let fixture = published().await;
        let catalog_path = fixture.directory.path().join("catalog.sqlite3");
        let fence = RwLock::new(());
        let cancellation = CancellationToken::new();
        reencode_published(
            fixture.request(&catalog_path, &fence, &cancellation),
            || true,
            |_| {},
        )
        .await
        .unwrap();
        let catalog = fixture.catalog();
        let level_19 = catalog.manifest(&fixture.reencoded_id()).unwrap().unwrap();
        assert_eq!(
            brotli_source(std::slice::from_ref(&fixture.published))
                .map(|manifest| manifest.manifest().artifact_id.clone()),
            Some(fixture.published.manifest().artifact_id.clone())
        );
        // A signed manifest is not re-encoded: its key is not here.
        let mut signed = serde_json::to_value(level_19.manifest()).unwrap();
        signed["signature"] = serde_json::json!({
            "algorithm": "Ed25519",
            "keyId": "key-1",
            "signatureBase64": "A".repeat(44),
        });
        let signed =
            ValidatedArtifactManifest::parse(&serde_json::to_vec(&signed).unwrap()).unwrap();
        assert!(brotli_source(std::slice::from_ref(&signed)).is_none());
        let level_12 = catalog
            .manifest(&fixture.published.manifest().artifact_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            brotli_source(&[level_12, level_19])
                .map(|manifest| manifest.manifest().artifact_id.clone()),
            Some(fixture.reencoded_id())
        );
    }
}
