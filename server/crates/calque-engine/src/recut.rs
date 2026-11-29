//! Re-cutting the source-wide artifact once the log has grown past it, and
//! trimming the canonical log behind the oldest cut still in use.
//!
//! A cold load replays every entry appended since the cut it was planned
//! from. Once those entries hold `tail_ratio` bytes per decoded artifact byte,
//! the backend cuts the scope again through the path a fenced generation's
//! publication takes, and the planner hands every later plan the newer cut.
//! An older cut stays published, with every entry after it, while those
//! entries hold at most `keep_ratio` bytes per decoded byte of the newest
//! cut's artifact, so a page that stored it catches up from it. Until a plan
//! expires, its catalog pin keeps its cut and its retention lease every entry
//! after it.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use time::{format_description::well_known::Rfc3339, OffsetDateTime};

use artifact_contract::ValidatedArtifactManifest;
use canonical_log::LogError;
use source_control::ActivatedSource;
use sync_types::OpaqueCursor;
use tokio_util::sync::CancellationToken;

use crate::GenerationArtifactPublisher;

/// The tail ratio `calque dev` and `calque serve` re-cut at unless told
/// otherwise: 1/32, the ratio the re-cut's benchmark runs measured. Live
/// updates were slower while re-cuts ran. 0 turns re-cutting off; the log is
/// trimmed either way.
pub const DEFAULT_RECUT_TAIL_RATIO: f64 = 0.03125;
/// The least time from one re-cut's start to the next unless told otherwise.
pub const DEFAULT_RECUT_MIN_INTERVAL: Duration = Duration::from_secs(60);
/// The log since an older cut, in bytes per decoded byte of the newest cut's
/// artifact, up to which `calque dev` and `calque serve` keep that cut unless
/// told otherwise: eight re-cuts at the default tail ratio.
pub const DEFAULT_RECUT_KEEP_RATIO: f64 = 0.25;

/// Entries trimmed per retention transaction. A trim locks the head row every
/// append locks, so one chunk is the longest it holds an append back.
pub(crate) const TRIM_CHUNK_RECORDS: u64 = 1_024;
/// How often the log is measured against the newest cut.
pub(crate) const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RecutPolicy {
    /// A re-cut starts once the entries appended since the newest cut hold
    /// this many bytes per decoded byte of its artifact. Zero never re-cuts;
    /// the log is still trimmed.
    pub tail_ratio: f64,
    /// The least time from the newest cut, or from the last re-cut's start,
    /// to the next re-cut.
    pub min_interval: Duration,
    /// An older cut stays published while the log since it holds at most this
    /// many bytes per decoded byte of the newest cut's artifact. Zero keeps
    /// only the newest cut.
    pub keep_ratio: f64,
}

impl Default for RecutPolicy {
    fn default() -> Self {
        Self {
            tail_ratio: DEFAULT_RECUT_TAIL_RATIO,
            min_interval: DEFAULT_RECUT_MIN_INTERVAL,
            keep_ratio: DEFAULT_RECUT_KEEP_RATIO,
        }
    }
}

impl RecutPolicy {
    /// Whether `tail_bytes` since a cut whose artifact decodes to
    /// `artifact_bytes` is due a re-cut.
    pub(crate) fn due(&self, tail_bytes: u64, artifact_bytes: u64) -> bool {
        self.tail_ratio > 0.0 && tail_bytes as f64 >= self.tail_ratio * artifact_bytes as f64
    }

    /// Whether `min_interval` has passed, at `now` in Unix microseconds,
    /// since the newest cut was made and since the last re-cut started
    /// `since_started` ago.
    pub(crate) fn rested(
        &self,
        cut_at: Option<i64>,
        now: i64,
        since_started: Option<Duration>,
    ) -> bool {
        let interval = i64::try_from(self.min_interval.as_micros()).unwrap_or(i64::MAX);
        !cut_at.is_some_and(|at| now.saturating_sub(at) < interval)
            && !since_started.is_some_and(|elapsed| elapsed < self.min_interval)
    }

    /// Whether a brotli encode starting now, expected to take `estimate`,
    /// ends before the next re-cut would cancel it. That re-cut starts once
    /// `min_interval` has passed since the newest cut, made `cut_age` ago,
    /// and since the last re-cut started `since_started` ago, and once the
    /// tail is due, projected at the rate it grew since the cut. With no
    /// estimate or no cut time, or with re-cutting off, it fits.
    pub(crate) fn brotli_fits(
        &self,
        tail_bytes: u64,
        artifact_bytes: u64,
        cut_age: Option<Duration>,
        since_started: Option<Duration>,
        estimate: Option<Duration>,
    ) -> bool {
        let (Some(estimate), Some(cut_age)) = (estimate, cut_age) else {
            return true;
        };
        if self.tail_ratio <= 0.0 {
            return true;
        }
        let threshold = self.threshold_bytes(artifact_bytes);
        let due_in = if tail_bytes >= threshold {
            Duration::ZERO
        } else if tail_bytes == 0 {
            return true;
        } else {
            let remaining = (threshold - tail_bytes) as f64 / tail_bytes as f64;
            Duration::try_from_secs_f64(cut_age.as_secs_f64() * remaining).unwrap_or(Duration::MAX)
        };
        let rested_in = self.min_interval.saturating_sub(cut_age).max(
            since_started.map_or(Duration::ZERO, |since| {
                self.min_interval.saturating_sub(since)
            }),
        );
        estimate < due_in.max(rested_in)
    }

    /// The tail a re-cut starts at, in bytes; zero when re-cutting is off.
    pub(crate) fn threshold_bytes(&self, artifact_bytes: u64) -> u64 {
        if self.tail_ratio > 0.0 {
            (self.tail_ratio * artifact_bytes as f64).ceil() as u64
        } else {
            0
        }
    }

    /// Whether an older cut whose log since it holds `since_bytes` stays
    /// published beside a newest cut whose artifact decodes to
    /// `artifact_bytes`.
    pub(crate) fn keeps(&self, since_bytes: u64, artifact_bytes: u64) -> bool {
        self.keep_ratio > 0.0 && since_bytes as f64 <= self.keep_ratio * artifact_bytes as f64
    }
}

/// What `calque dev` and `calque serve` hand `LocalBackend` to re-cut and
/// trim in the background.
pub struct RecutConfig {
    /// Shared with the fenced generation's publication, so the two never
    /// build at once.
    pub publisher: Arc<GenerationArtifactPublisher>,
    pub policy: RecutPolicy,
    /// The process's own: cancelling it stops the maintenance thread.
    pub cancellation: CancellationToken,
}

/// The newest cut `published` holds, when it was made in Unix
/// microseconds, and the decoded size of its artifact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NewestCut {
    pub(crate) cursor: OpaqueCursor,
    pub(crate) sequence: u64,
    pub(crate) cut_at: Option<i64>,
    pub(crate) decoded_bytes: u64,
}

pub(crate) fn newest_cut(
    published: &[ValidatedArtifactManifest],
    source: &ActivatedSource,
) -> Option<NewestCut> {
    published
        .iter()
        .filter_map(|manifest| {
            let cursor = &manifest.manifest().pit.snapshot_cursor;
            let position = source
                .cursor_codec()
                .decode_for_epoch(cursor, source.source_epoch())
                .ok()?;
            let cut_at = OffsetDateTime::parse(&manifest.manifest().created_at, &Rfc3339)
                .ok()
                .and_then(|at| i64::try_from(at.unix_timestamp_nanos() / 1_000).ok());
            Some(NewestCut {
                cursor: cursor.clone(),
                sequence: position.sequence,
                cut_at,
                decoded_bytes: manifest.manifest().decoded.bytes,
            })
        })
        .max_by_key(|cut| cut.sequence)
}

/// The lowest sequence the log must keep: the first entry after the newest
/// cut, which a new plan catches up from, and the first the change tail has
/// not read yet. Each plan's lease keeps the log from its own start.
pub(crate) fn retention_floor(newest_cut: u64, tail_head: Option<u64>) -> u64 {
    tail_head
        .map_or(newest_cut, |tail| tail.min(newest_cut))
        .saturating_add(1)
}

/// What a maintenance pass does with the published cuts older than the
/// newest.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct OlderCuts<T> {
    /// The sequence of the oldest cut kept, or of the newest cut when none is.
    pub(crate) kept_from: u64,
    pub(crate) kept: Vec<T>,
    pub(crate) retired: Vec<T>,
}

/// Keeps each older cut, given as its sequence or none for a cursor this
/// source cannot read, whose entries after it the log still holds from
/// `minimum_retained` and hold no more than `policy` keeps: the bytes `span`
/// reads between it and the newest cut, plus `tail_bytes` after the newest.
/// Every other is retired.
pub(crate) fn sort_older_cuts<T>(
    policy: &RecutPolicy,
    newest: &NewestCut,
    tail_bytes: u64,
    minimum_retained: u64,
    older: Vec<(T, Option<u64>)>,
    mut span: impl FnMut(u64) -> Result<u64, LogError>,
) -> Result<OlderCuts<T>, LogError> {
    let mut sorted = OlderCuts {
        kept_from: newest.sequence,
        kept: Vec::new(),
        retired: Vec::new(),
    };
    for (cut, sequence) in older {
        let kept = match sequence {
            Some(sequence)
                if policy.keep_ratio > 0.0
                    && sequence < newest.sequence
                    && sequence.saturating_add(1) >= minimum_retained =>
            {
                let since = span(sequence)?.saturating_add(tail_bytes);
                policy
                    .keeps(since, newest.decoded_bytes)
                    .then_some(sequence)
            }
            _ => None,
        };
        match kept {
            Some(sequence) => {
                sorted.kept_from = sorted.kept_from.min(sequence);
                sorted.kept.push(cut);
            }
            None => sorted.retired.push(cut),
        }
    }
    Ok(sorted)
}

/// The bytes of the log between an older cut and the newest, which do not
/// change while both are published, read once per pair.
#[derive(Debug, Default)]
pub(crate) struct SpanMeter {
    measured: BTreeMap<(u64, u64), u64>,
}

impl SpanMeter {
    pub(crate) fn between(
        &mut self,
        older: u64,
        newest: u64,
        bytes_between: impl FnOnce(u64, u64) -> Result<u64, LogError>,
    ) -> Result<u64, LogError> {
        if let Some(bytes) = self.measured.get(&(older, newest)) {
            return Ok(*bytes);
        }
        let bytes = bytes_between(older, newest)?;
        self.measured.insert((older, newest), bytes);
        Ok(bytes)
    }

    /// Forgets every span that does not end at `newest`.
    pub(crate) fn ending_at(&mut self, newest: u64) {
        self.measured.retain(|(_, to), _| *to == newest);
    }
}

/// Raises the log's retention floor from `retained` toward `floor`, one
/// chunk at a time: `chunk` asks the log to keep nothing below its argument
/// and returns the floor the log then reports. The log clamps each request
/// by the leases it holds, so a chunk that does not move the floor ends the
/// trim.
pub(crate) fn trim(
    retained: u64,
    floor: u64,
    mut chunk: impl FnMut(u64) -> Result<u64, LogError>,
) -> Result<u64, LogError> {
    let mut retained = retained;
    while retained < floor {
        let reached = chunk(retained.saturating_add(TRIM_CHUNK_RECORDS).min(floor))?;
        if reached <= retained {
            break;
        }
        retained = reached;
    }
    Ok(retained)
}

/// The bytes of the entries appended since a cut, read a step at a time.
#[derive(Debug, Default)]
pub(crate) struct TailMeter {
    /// The cut measured from, the sequence measured through, and the bytes.
    measured: Option<(u64, u64, u64)>,
}

impl TailMeter {
    /// The tail's bytes after `cut` through `head`. `bytes_between(after,
    /// through)` reads only the entries not measured yet; a new cut starts
    /// the count again.
    pub(crate) fn measure(
        &mut self,
        cut: u64,
        head: u64,
        bytes_between: impl FnOnce(u64, u64) -> Result<u64, LogError>,
    ) -> Result<u64, LogError> {
        let (through, bytes) = match self.measured {
            Some((measured_cut, through, bytes)) if measured_cut == cut && through <= head => {
                (through, bytes)
            }
            _ => (cut, 0),
        };
        let bytes = if head > through {
            bytes.saturating_add(bytes_between(through, head)?)
        } else {
            bytes
        };
        self.measured = Some((cut, head.max(through), bytes));
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn newest(sequence: u64, decoded_bytes: u64) -> NewestCut {
        NewestCut {
            cursor: OpaqueCursor::parse("newest").unwrap(),
            sequence,
            cut_at: None,
            decoded_bytes,
        }
    }

    fn keeping(keep_ratio: f64) -> RecutPolicy {
        RecutPolicy {
            keep_ratio,
            ..RecutPolicy::default()
        }
    }

    #[test]
    fn an_older_cut_is_kept_while_the_log_since_it_holds_at_most_the_keep_ratio() {
        let policy = keeping(0.25);
        assert!(policy.keeps(250, 1_000));
        assert!(!policy.keeps(251, 1_000));
        assert!(!keeping(0.0).keeps(0, 1_000));
        // The log since cut 10 is the 200 bytes up to the newest cut at 40
        // and the 50 after it; since cut 5, 20 more.
        let spans = BTreeMap::from([(10, 200), (5, 220)]);
        let sorted = sort_older_cuts(
            &policy,
            &newest(40, 1_000),
            50,
            1,
            vec![("a", Some(10)), ("b", Some(5))],
            |sequence| Ok(spans[&sequence]),
        )
        .unwrap();
        assert_eq!(
            sorted,
            OlderCuts {
                kept_from: 10,
                kept: vec!["a"],
                retired: vec!["b"]
            }
        );
    }

    #[test]
    fn a_cut_the_log_no_longer_follows_or_cannot_place_is_retired() {
        let sorted = sort_older_cuts(
            &keeping(0.25),
            &newest(40, 1_000),
            0,
            12,
            vec![("trimmed", Some(10)), ("held", Some(11)), ("unread", None)],
            |_| Ok(0),
        )
        .unwrap();
        assert_eq!(
            sorted,
            OlderCuts {
                kept_from: 11,
                kept: vec!["held"],
                retired: vec!["trimmed", "unread"]
            }
        );
    }

    #[test]
    fn a_keep_ratio_of_zero_retires_every_older_cut_and_measures_nothing() {
        let sorted = sort_older_cuts(
            &keeping(0.0),
            &newest(40, 1_000),
            0,
            1,
            vec![("a", Some(39))],
            |_| panic!("nothing is measured"),
        )
        .unwrap();
        assert_eq!(
            sorted,
            OlderCuts {
                kept_from: 40,
                kept: vec![],
                retired: vec!["a"]
            }
        );
    }

    #[test]
    fn a_span_is_read_once_until_the_newest_cut_moves() {
        let mut spans = SpanMeter::default();
        assert_eq!(spans.between(10, 40, |_, _| Ok(7)).unwrap(), 7);
        assert_eq!(
            spans.between(10, 40, |_, _| panic!("read again")).unwrap(),
            7
        );
        spans.ending_at(50);
        assert_eq!(spans.between(10, 40, |_, _| Ok(9)).unwrap(), 9);
    }

    #[test]
    fn the_floor_keeps_the_entry_after_the_newest_cut() {
        assert_eq!(retention_floor(40, None), 41);
        assert_eq!(retention_floor(0, None), 1);
        assert_eq!(retention_floor(u64::MAX, None), u64::MAX);
    }

    #[test]
    fn the_floor_keeps_every_entry_the_change_tail_has_not_read() {
        assert_eq!(retention_floor(40, Some(30)), 31);
        assert_eq!(retention_floor(40, Some(90)), 41);
    }

    #[test]
    fn a_re_cut_is_due_at_its_ratio_and_never_at_zero() {
        let policy = RecutPolicy {
            tail_ratio: 0.25,
            min_interval: Duration::ZERO,
            keep_ratio: 0.0,
        };
        assert!(!policy.due(249, 1_000));
        assert!(policy.due(250, 1_000));
        assert_eq!(policy.threshold_bytes(1_000), 250);
        let off = RecutPolicy {
            tail_ratio: 0.0,
            ..policy
        };
        assert!(!off.due(u64::MAX, 1));
        assert_eq!(off.threshold_bytes(1_000), 0);
    }

    #[test]
    fn the_default_policy_re_cuts_at_1_32_of_the_artifact_and_rests_a_minute() {
        let policy = RecutPolicy::default();
        assert_eq!(policy.tail_ratio, 1.0 / 32.0);
        assert_eq!(policy.min_interval, Duration::from_secs(60));
        assert_eq!(policy.keep_ratio, 0.25);
        assert!(!policy.due(31, 1_024));
        assert!(policy.due(32, 1_024));
        assert_eq!(policy.threshold_bytes(1_024), 32);
    }

    #[test]
    fn a_brotli_encode_fits_only_if_it_ends_before_the_next_re_cut() {
        let policy = RecutPolicy::default();
        let seconds = Duration::from_secs;
        let fits = |tail, age, since: Option<u64>, estimate| {
            policy.brotli_fits(
                tail,
                1_024,
                Some(seconds(age)),
                since.map(seconds),
                Some(seconds(estimate)),
            )
        };
        // Steady writes: the tail was due within seconds, so the interval
        // decides, and 40 s left of it holds a 39 s encode and not a 40 s one.
        assert!(fits(32, 20, Some(20), 39));
        assert!(!fits(32, 20, Some(20), 40));
        // A re-cut started since the cut was made, and the interval runs
        // from its start.
        assert!(fits(32, 20, Some(10), 49));
        assert!(!fits(32, 20, Some(10), 50));
        // Slower writes: 8 bytes in 20 s reach 32 in another 60 s, past the
        // interval's 40.
        assert!(fits(8, 20, Some(20), 59));
        assert!(!fits(8, 20, Some(20), 60));
        // After a burst, the projection lengthens as the cut ages.
        assert!(!fits(16, 30, None, 60));
        assert!(fits(16, 90, None, 60));
        // No writes since the cut, no estimate yet, or no re-cuts.
        assert!(fits(0, 20, Some(20), 3_600));
        assert!(policy.brotli_fits(32, 1_024, Some(seconds(20)), None, None));
        assert!(policy.brotli_fits(32, 1_024, None, None, Some(seconds(3_600))));
        let off = RecutPolicy {
            tail_ratio: 0.0,
            ..policy
        };
        assert!(off.brotli_fits(u64::MAX, 1, Some(seconds(0)), None, Some(seconds(3_600))));
    }

    #[test]
    fn a_re_cut_waits_its_interval_after_the_newest_cut_and_after_the_last_start() {
        let policy = RecutPolicy {
            tail_ratio: 0.25,
            min_interval: Duration::from_secs(60),
            keep_ratio: 0.0,
        };
        let minute = 60_000_000;
        assert!(policy.rested(None, minute, None));
        assert!(policy.rested(Some(0), minute, None));
        assert!(!policy.rested(Some(1), minute, None));
        assert!(policy.rested(Some(0), minute, Some(Duration::from_secs(60))));
        assert!(!policy.rested(Some(0), minute, Some(Duration::from_secs(59))));
        assert!(!policy.rested(None, minute, Some(Duration::ZERO)));
        let eager = RecutPolicy {
            min_interval: Duration::ZERO,
            ..policy
        };
        assert!(eager.rested(Some(minute), minute, Some(Duration::ZERO)));
    }

    #[test]
    fn the_tail_is_read_once_per_entry_and_again_from_a_new_cut() {
        let mut meter = TailMeter::default();
        let mut reads = Vec::new();
        let mut measure = |meter: &mut TailMeter, cut, head| {
            meter
                .measure(cut, head, |after, through| {
                    reads.push((after, through));
                    Ok((through - after) * 10)
                })
                .unwrap()
        };
        assert_eq!(measure(&mut meter, 100, 100), 0);
        assert_eq!(measure(&mut meter, 100, 140), 400);
        assert_eq!(measure(&mut meter, 100, 150), 500);
        assert_eq!(measure(&mut meter, 100, 150), 500);
        assert_eq!(measure(&mut meter, 150, 152), 20);
        assert_eq!(reads, [(100, 140), (140, 150), (150, 152)]);
    }

    /// A log whose floor moves as asked, never past its head or a lease it
    /// holds, and that can refuse a chunk.
    struct LeasedLog {
        head: u64,
        retained: u64,
        lease: Option<u64>,
        requests: Vec<u64>,
        refuse_at: Option<usize>,
    }

    impl LeasedLog {
        fn new(lease: Option<u64>, refuse_at: Option<usize>) -> Self {
            Self {
                head: 5_000,
                retained: 1,
                lease,
                requests: Vec::new(),
                refuse_at,
            }
        }

        fn trim(&mut self, floor: u64) -> Result<u64, LogError> {
            trim(self.retained, floor, |minimum| {
                if self.refuse_at == Some(self.requests.len()) {
                    return Err(LogError::PostgresUnavailable);
                }
                self.requests.push(minimum);
                let mut retained = minimum.max(self.retained).min(self.head + 1);
                if let Some(lease) = self.lease {
                    retained = retained.min(lease);
                }
                self.retained = retained;
                Ok(retained)
            })
        }
    }

    #[test]
    fn a_trim_moves_in_chunks_and_never_past_its_floor() {
        let mut log = LeasedLog::new(None, None);
        assert_eq!(log.trim(2_500).unwrap(), 2_500);
        assert_eq!(log.requests, [1_025, 2_049, 2_500]);
        assert_eq!(log.trim(2_500).unwrap(), 2_500);
        assert_eq!(log.requests.len(), 3);
    }

    #[test]
    fn a_trim_a_lease_holds_back_stops_at_the_lease() {
        let mut log = LeasedLog::new(Some(1_500), None);
        assert_eq!(log.trim(2_500).unwrap(), 1_500);
        assert_eq!(log.requests, [1_025, 2_049, 2_500]);
    }

    #[test]
    fn a_refused_chunk_ends_the_trim_with_its_error() {
        let mut log = LeasedLog::new(None, Some(1));
        assert!(matches!(
            log.trim(2_500),
            Err(LogError::PostgresUnavailable)
        ));
        assert_eq!(log.retained, 1_025);
    }
}
