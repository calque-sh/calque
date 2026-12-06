//! A packed body's brotli stream, encoded as consecutive parts on several
//! threads at once and joined into one stream.
//!
//! The first part is an appendable stream at the covering window, whose
//! header the joined stream keeps. Each later part is a catable stream at a
//! smaller window whose encoder reads up to [`DICTIONARY_BYTES`] of the body
//! before the part as a dictionary, so its matches reach back across the
//! part's start as one encoder's would. The brotli crate's own threaded
//! encoder joins its parts the same way, at one window for all of them. A
//! decoder reads one standard stream.

use std::{
    collections::BTreeMap,
    io::{self, Write},
    num::NonZeroUsize,
    ops::Range,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
};

use brotli::{
    concat::{BroCatli, BroCatliResult},
    enc::{
        encode::{BrotliEncoderDestroyInstance, BrotliEncoderOperation, BrotliEncoderStateStruct},
        BrotliEncoderParams, StandardAlloc, UnionHasher,
    },
};
use tokio_util::sync::CancellationToken;

use super::{compress_brotli, RepresentationError, IO_BUFFER_BYTES};

/// The most parts, and threads, one encode splits into.
const MAX_PARTS: usize = 8;
/// A body splits into parts at least this long, so one under twice this is
/// encoded whole.
const MIN_PART_BYTES: usize = 2 * 1024 * 1024;
/// Each part after the first encodes at this window, under the covering one:
/// its match tree holds 32 MiB where a 32 MiB window's holds 256 MiB.
pub(super) const PART_WINDOW_BITS: u8 = 22;
/// The most of the body before a part that its encoder reads as a
/// dictionary at [`PART_WINDOW_BITS`]: the window, less the 16 bytes brotli
/// keeps back.
const DICTIONARY_BYTES: usize = (1 << PART_WINDOW_BITS) - 16;
/// The split estimates each block of this many body bytes, or of a sixteenth
/// of an even part where that is shorter.
const ESTIMATE_BLOCK_BYTES: usize = 128 * 1024;
/// A block's estimated encode time is this many nanoseconds for each byte of
/// its zstd level-1 length, plus [`NANOS_PER_BYTE`] for each of its bytes.
/// These and [`DICTIONARY_NANOS_PER_BYTE`] were fitted to the parts of the
/// 100k content-v1 body, at quality 11 in the 6-CPU VM.
const NANOS_PER_ZSTD_BYTE: u64 = 633;
/// See [`NANOS_PER_ZSTD_BYTE`].
const NANOS_PER_BYTE: u64 = 786;
/// Reading a dictionary byte costs a later part about this many nanoseconds.
const DICTIONARY_NANOS_PER_BYTE: u64 = 367;

/// How many parts a body of `body_bytes` splits into: one for each thread the
/// machine runs at once, up to [`MAX_PARTS`], each at least
/// [`MIN_PART_BYTES`]. One means the body is encoded whole.
pub(super) fn part_count(body_bytes: u64) -> usize {
    let threads = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
    let longest = usize::try_from(body_bytes).unwrap_or(usize::MAX) / MIN_PART_BYTES;
    threads.min(MAX_PARTS).min(longest).max(1)
}

/// Splits `body` into at most `parts` consecutive ranges whose estimated
/// encode times are as even as whole estimate blocks allow. A part's estimate
/// is the sum of its blocks', each from its length and its zstd level-1
/// length, plus the cost of reading its dictionary.
pub(super) fn split(body: &[u8], parts: usize) -> Vec<Range<usize>> {
    let block_bytes = ESTIMATE_BLOCK_BYTES
        .min(body.len().div_ceil(parts.max(1) * 16))
        .max(1);
    let weights: Vec<u64> = body
        .chunks(block_bytes)
        .map(|block| {
            let zstd =
                zstd::bulk::compress(block, 1).map_or(block.len(), |compressed| compressed.len());
            NANOS_PER_ZSTD_BYTE * zstd as u64 + NANOS_PER_BYTE * block.len() as u64
        })
        .collect();
    let dictionary_cost = |block: usize| {
        (block * block_bytes).min(DICTIONARY_BYTES) as u64 * DICTIONARY_NANOS_PER_BYTE
    };
    // The first block of each part, filling each part up to `budget`.
    let starts = |budget: u64| {
        let mut starts = vec![0];
        let mut cost = 0;
        for (block, &weight) in weights.iter().enumerate() {
            if cost + weight > budget && block > starts[starts.len() - 1] {
                starts.push(block);
                cost = dictionary_cost(block);
            }
            cost += weight;
        }
        starts
    };
    // The smallest budget that needs no more than `parts` parts.
    let (mut low, mut high) = (1, weights.iter().sum::<u64>().max(1));
    while low < high {
        let budget = low + (high - low) / 2;
        if starts(budget).len() <= parts {
            high = budget;
        } else {
            low = budget + 1;
        }
    }
    let mut bounds: Vec<usize> = starts(low)
        .into_iter()
        .map(|block| block * block_bytes)
        .collect();
    bounds.push(body.len());
    bounds.windows(2).map(|pair| pair[0]..pair[1]).collect()
}

/// Encodes each of `parts` of `body` at `quality` on its own thread, in the
/// class of the calling one, and writes them to `output` in order as one
/// stream that declares `window_bits`. Each part after the first encodes at
/// `part_bits`, or at `window_bits` where that is smaller. A part ends a
/// metablock at each of `flush_at`, ascending offsets into the body, that
/// falls inside it. A part is written as soon as the parts before it are, so
/// the reader of `output` decodes while later parts encode.
///
/// The parts stop at their next input block once `cancellation` is
/// cancelled, which is returned as [`RepresentationError::Cancelled`], or
/// once a part or `output` fails, whose error is returned.
#[allow(clippy::too_many_arguments)]
pub(super) fn encode(
    body: &[u8],
    parts: &[Range<usize>],
    quality: u8,
    window_bits: u8,
    part_bits: u8,
    flush_at: &[u64],
    output: &mut impl Write,
    cancellation: &CancellationToken,
) -> Result<(), RepresentationError> {
    let part_bits = window_bits.min(part_bits);
    let failed = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let (sender, received) = mpsc::channel();
        for (index, range) in parts.iter().enumerate() {
            let sender = sender.clone();
            let failed = &failed;
            let bits = if index == 0 { window_bits } else { part_bits };
            background_thread::spawn_scoped(scope, move || {
                let part = encode_part(
                    body,
                    range.clone(),
                    quality,
                    bits,
                    flush_at,
                    cancellation,
                    failed,
                );
                if part.is_err() {
                    failed.store(true, Ordering::Relaxed);
                }
                // The receiver outlives every part.
                let _ = sender.send((index, part));
            });
        }
        drop(sender);
        let mut join = BroCatli::new();
        let mut buffer = vec![0_u8; IO_BUFFER_BYTES];
        let mut waiting = BTreeMap::new();
        let mut next = 0;
        let mut result = Ok(());
        for (index, part) in received {
            match part {
                Ok(Some(bytes)) => {
                    waiting.insert(index, bytes);
                }
                // A part that stopped for another's failure has nothing to
                // add to that failure.
                Ok(None) => {}
                Err(error) => {
                    if result.is_ok() {
                        result = Err(error);
                    }
                }
            }
            while result.is_ok() {
                let Some(bytes) = waiting.remove(&next) else {
                    break;
                };
                result = append(&mut join, &bytes, &mut buffer, output);
                next += 1;
            }
            if result.is_err() {
                failed.store(true, Ordering::Relaxed);
            }
        }
        result?;
        if next != parts.len() {
            return Err(io::Error::other("a brotli part ended without its stream").into());
        }
        finish(&mut join, &mut buffer, output)
    })
}

/// One part's stream, or `None` where it stopped because `failed` was set.
/// The part that starts the body is appendable; any other is catable and
/// reads up to its window of the bytes before it as its dictionary.
fn encode_part(
    body: &[u8],
    range: Range<usize>,
    quality: u8,
    window_bits: u8,
    flush_at: &[u64],
    cancellation: &CancellationToken,
    failed: &AtomicBool,
) -> Result<Option<Vec<u8>>, RepresentationError> {
    let mut encoder = BrotliEncoderStateStruct::new(StandardAlloc::default());
    encoder.params = BrotliEncoderParams {
        quality: i32::from(quality),
        lgwin: i32::from(window_bits),
        large_window: true,
        catable: range.start > 0,
        appendable: true,
        size_hint: range.len(),
        ..BrotliEncoderParams::default()
    };
    if range.start > 0 {
        let dictionary_bytes = (1_usize << window_bits) - 16;
        let dictionary = &body[range.start.saturating_sub(dictionary_bytes)..range.start];
        encoder.set_custom_dictionary_with_optional_precomputed_hasher(
            dictionary.len(),
            dictionary,
            UnionHasher::Uninit,
            true,
        );
    }
    let mut stream = Vec::with_capacity(range.len() / 2);
    let mut output_buffer = vec![0_u8; IO_BUFFER_BYTES];
    let mut flushes = flush_at
        .iter()
        .filter_map(|&at| usize::try_from(at).ok())
        .filter(|&at| at > range.start && at < range.end)
        .peekable();
    let mut position = range.start;
    let result = loop {
        if cancellation.is_cancelled() {
            break Err(RepresentationError::Cancelled);
        }
        if failed.load(Ordering::Relaxed) {
            break Ok(None);
        }
        let flush = flushes.peek().copied();
        let end = flush
            .unwrap_or(range.end)
            .min(position + IO_BUFFER_BYTES)
            .min(range.end);
        let operation = if end == range.end {
            BrotliEncoderOperation::BROTLI_OPERATION_FINISH
        } else if flush == Some(end) {
            flushes.next();
            BrotliEncoderOperation::BROTLI_OPERATION_FLUSH
        } else {
            BrotliEncoderOperation::BROTLI_OPERATION_PROCESS
        };
        if let Err(error) = compress_brotli(
            &mut encoder,
            operation,
            &body[position..end],
            &mut output_buffer,
            &mut stream,
        ) {
            break Err(error);
        }
        position = end;
        if position == range.end {
            break Ok(Some(stream));
        }
    };
    BrotliEncoderDestroyInstance(&mut encoder);
    result
}

/// Hands one part's stream to `join` and writes what it emits to `output`.
fn append(
    join: &mut BroCatli,
    part: &[u8],
    buffer: &mut [u8],
    output: &mut impl Write,
) -> Result<(), RepresentationError> {
    join.new_brotli_file();
    let mut read = 0;
    loop {
        let before = read;
        let mut written = 0;
        let result = join.stream(part, &mut read, buffer, &mut written);
        output.write_all(&buffer[..written])?;
        match result {
            BroCatliResult::NeedsMoreInput | BroCatliResult::Success if read == part.len() => {
                return Ok(());
            }
            BroCatliResult::NeedsMoreOutput
            | BroCatliResult::NeedsMoreInput
            | BroCatliResult::Success
                if read > before || written > 0 => {}
            other => return Err(join_failed(other)),
        }
    }
}

/// Ends the joined stream.
fn finish(
    join: &mut BroCatli,
    buffer: &mut [u8],
    output: &mut impl Write,
) -> Result<(), RepresentationError> {
    loop {
        let mut written = 0;
        let result = join.finish(buffer, &mut written);
        output.write_all(&buffer[..written])?;
        match result {
            BroCatliResult::NeedsMoreOutput => {}
            BroCatliResult::Success => return Ok(()),
            other => return Err(join_failed(other)),
        }
    }
}

fn join_failed(result: BroCatliResult) -> RepresentationError {
    io::Error::other(format!("joining the brotli parts failed: {result:?}")).into()
}

#[cfg(test)]
mod tests {
    use std::{io::Read, path::PathBuf};

    use sha2::{Digest, Sha256};

    use super::*;

    /// `bytes` of a deterministic generator's output, from `seed`.
    fn generated(bytes: usize, seed: u64, mut emit: impl FnMut(u64, &mut Vec<u8>)) -> Vec<u8> {
        let mut state = seed;
        let mut output = Vec::with_capacity(bytes + 16);
        while output.len() < bytes {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            emit(state >> 33, &mut output);
        }
        output.truncate(bytes);
        output
    }

    /// Words of a few hundred, which brotli shortens about as it does text.
    fn words(bytes: usize, seed: u64) -> Vec<u8> {
        const SYLLABLES: [&str; 12] = [
            "ka", "lo", "mi", "tra", "ven", "sor", "pel", "qui", "ra", "dun", "ex", "zo",
        ];
        generated(bytes, seed, |random, output| {
            for at in 0..1 + random % 3 {
                output.extend_from_slice(
                    SYLLABLES[(random >> (4 * at + 2)) as usize % 12].as_bytes(),
                );
            }
            output.push(if random % 11 == 0 { b'\n' } else { b' ' });
        })
    }

    /// Bytes brotli does not shorten.
    fn noise(bytes: usize, seed: u64) -> Vec<u8> {
        generated(bytes, seed, |random, output| {
            output.extend_from_slice(&random.to_le_bytes()[..4]);
        })
    }

    fn decoded(stream: &[u8]) -> Vec<u8> {
        let mut decoded = Vec::new();
        brotli::Decompressor::new(stream, 64 * 1024)
            .read_to_end(&mut decoded)
            .unwrap();
        decoded
    }

    fn encoded(
        body: &[u8],
        parts: &[Range<usize>],
        quality: u8,
        window_bits: u8,
        flush_at: &[u64],
    ) -> Vec<u8> {
        let mut output = Vec::new();
        encode(
            body,
            parts,
            quality,
            window_bits,
            PART_WINDOW_BITS,
            flush_at,
            &mut output,
            &CancellationToken::new(),
        )
        .unwrap();
        output
    }

    /// The joined stream declares the window it is asked for, whether the
    /// parts share it or the first part's is larger than the others', and
    /// decodes to the body.
    #[test]
    fn parts_join_into_one_stream_that_declares_the_covering_window() {
        let body = words(300_000, 1);
        for parts in [1, 2, 5] {
            let ranges = split(&body, parts);
            assert_eq!(ranges.len(), parts);
            let stream = encoded(&body, &ranges, 11, 19, &[1_000, 150_000, 299_999]);
            assert_eq!([stream[0], stream[1] & 0x3f], [0x11, 19], "{parts} parts");
            assert_eq!(decoded(&stream), body, "{parts} parts");
        }
        let body = words(5 * 1024 * 1024 + 7, 2);
        let ranges = split(&body, 3);
        assert_eq!(ranges.len(), 3);
        let stream = encoded(&body, &ranges, 5, 25, &[]);
        assert_eq!([stream[0], stream[1] & 0x3f], [0x11, 25]);
        assert_eq!(decoded(&stream), body);
    }

    /// A part reads the body before it as a dictionary, so a part that
    /// repeats the one before it adds next to nothing to the stream.
    #[test]
    fn a_part_matches_the_body_before_it() {
        let half = noise(200_000, 3);
        let body = [half.as_slice(), half.as_slice()].concat();
        let stream = encoded(&body, &[0..half.len(), half.len()..body.len()], 11, 19, &[]);
        assert_eq!(decoded(&stream), body);
        assert!(
            stream.len() < half.len() + half.len() / 100,
            "{} bytes",
            stream.len()
        );
    }

    /// Noise, which zstd level 1 cannot shorten, is estimated at almost twice
    /// as many zeros, so the first part ends within a million bytes of the
    /// noise's end and is shorter than the second, and each part of zeros
    /// after the second is shorter than the one before for the longer
    /// dictionary it reads.
    #[test]
    fn a_split_covers_the_body_in_order_and_evens_out_its_estimate() {
        let body = [noise(1_000_000, 4), vec![0; 3_000_000]].concat();
        let ranges = split(&body, 4);
        assert_eq!(ranges.len(), 4);
        assert_eq!(ranges[0].start, 0);
        assert_eq!(ranges[3].end, body.len());
        for pair in ranges.windows(2) {
            assert_eq!(pair[0].end, pair[1].start);
        }
        assert!(
            (1_000_000..2_000_000).contains(&ranges[0].end),
            "{ranges:?}"
        );
        assert!(ranges[0].len() < ranges[1].len(), "{ranges:?}");
        for pair in ranges[1..].windows(2) {
            assert!(pair[0].len() > pair[1].len(), "{ranges:?}");
        }
    }

    /// The checked-in stream whose later parts each start past what their
    /// window holds, so each reads the end of the body before it as its
    /// dictionary and not all of it, as every part after the first of a body
    /// over 4 MiB does. Each later part opens with a copy of the 65,000 bytes
    /// before it, which only its dictionary holds. The client's decoder worker
    /// decodes it in `columnar-decoder-worker.test.ts`. Regenerate after an
    /// intended encoder change with `CALQUE_WRITE_PACKED_BROTLI_FIXTURE=1
    /// cargo test -p snapshot-pipeline checked_in_parts`.
    #[test]
    fn the_checked_in_parts_stream_with_dictionaries_short_of_the_body_is_this_encode_s() {
        const WINDOW_BITS: u8 = 18;
        const PART_BITS: u8 = 16;
        const COPIED: usize = 65_000;
        let mut body = words(70_000, 7);
        for seed in [8, 9] {
            let end = body.len();
            body.extend_from_within(end - COPIED..end);
            body.extend(words(1_000, seed));
        }
        let ranges = [0..70_000, 70_000..136_000, 136_000..body.len()];
        for range in &ranges[1..] {
            assert!(range.start > (1 << PART_BITS) - 16 && range.len() > 1 << PART_BITS);
        }
        let encode_parts = |ranges: &[Range<usize>], flush_at: &[u64]| {
            let mut stream = Vec::new();
            encode(
                &body,
                ranges,
                11,
                WINDOW_BITS,
                PART_BITS,
                flush_at,
                &mut stream,
                &CancellationToken::new(),
            )
            .unwrap();
            stream
        };
        let stream = encode_parts(&ranges, &[30_000, 100_000, 170_000]);
        assert_eq!([stream[0], stream[1] & 0x3f], [0x11, WINDOW_BITS]);
        assert_eq!(decoded(&stream), body);
        // The copies cost next to nothing, so each part read its dictionary.
        let first = encode_parts(&ranges[..1], &[30_000]);
        assert!(
            stream.len() < first.len() + 2_000,
            "{} bytes against {}",
            stream.len(),
            first.len()
        );

        let target = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../spec/fixtures/packed-brotli-large-window");
        let record = serde_json::json!({
            "bodyBytes": body.len(),
            "bodySha256": hex::encode(Sha256::digest(&body)),
            "encodedBytes": stream.len(),
            "encodedSha256": hex::encode(Sha256::digest(&stream)),
            "parts": ranges.iter().map(|range| range.start).collect::<Vec<_>>(),
            "partWindowBits": PART_BITS,
            "windowBits": WINDOW_BITS,
        });
        let record = format!("{}\n", serde_json::to_string_pretty(&record).unwrap());
        if std::env::var_os("CALQUE_WRITE_PACKED_BROTLI_FIXTURE").is_some() {
            std::fs::write(target.join("parts-short-dictionaries.br"), &stream).unwrap();
            std::fs::write(target.join("parts-short-dictionaries.json"), &record).unwrap();
        }
        assert_eq!(
            std::fs::read(target.join("parts-short-dictionaries.br")).unwrap(),
            stream
        );
        assert_eq!(
            std::fs::read_to_string(target.join("parts-short-dictionaries.json")).unwrap(),
            record
        );
    }

    #[test]
    fn a_body_splits_into_a_part_a_thread_each_at_least_the_shortest_part() {
        let threads = std::thread::available_parallelism()
            .map_or(1, NonZeroUsize::get)
            .min(MAX_PARTS);
        let shortest = MIN_PART_BYTES as u64;
        assert_eq!(part_count(0), 1);
        assert_eq!(part_count(2 * shortest - 1), 1);
        assert_eq!(part_count(2 * shortest), threads.min(2));
        assert_eq!(part_count(u64::MAX), threads);
    }

    struct Failing;

    impl Write for Failing {
        fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
            Err(io::Error::other("full"))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A cancel ends every part and is what the encode returns; so is an
    /// output that fails.
    #[test]
    fn a_cancel_or_a_failed_output_ends_the_encode_with_its_error() {
        let body = words(400_000, 5);
        let ranges = split(&body, 4);
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let mut output = Vec::new();
        assert!(matches!(
            encode(
                &body,
                &ranges,
                11,
                19,
                PART_WINDOW_BITS,
                &[],
                &mut output,
                &cancelled
            ),
            Err(RepresentationError::Cancelled)
        ));
        assert!(output.is_empty());
        assert!(matches!(
            encode(&body, &ranges, 11, 19, PART_WINDOW_BITS, &[], &mut Failing, &CancellationToken::new()),
            Err(RepresentationError::Io(error)) if error.to_string() == "full"
        ));
    }
}
