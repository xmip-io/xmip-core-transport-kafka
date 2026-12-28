//! What a producer compressed a batch's records with, read back: gzip,
//! Snappy, LZ4 and zstd, as a batch's attributes name them. What Xmip
//! writes is uncompressed, which every broker takes.
//!
//! The bytes are a Party's, so none makes more than [`MAX_MESSAGE`]: a
//! batch that decompresses to more is refused as it is read, before more
//! than that is held.

use std::fmt::Display;
use std::io::Read;

use codec::cursor::Cursor;
use transport::error::{Result, fitting, protocol_error};

use crate::wire::MAX_MESSAGE;

/// The attribute bits that name the compression.
const CODEC: i16 = 0b111;

/// How the Java client frames Snappy: this magic and two versions, then
/// blocks, each behind its length. Other clients write one bare block.
const FRAMED_SNAPPY: &[u8] = b"\x82SNAPPY\0";

/// The two INT32 versions after [`FRAMED_SNAPPY`].
const SNAPPY_VERSIONS: usize = 8;

/// The records of a batch, compressed as its `attributes` say: `None` where
/// they are not, and are read where they stand.
///
/// # Errors
/// A compression Kafka does not number, bytes that are not of it, or more
/// than [`MAX_MESSAGE`] of them.
pub(crate) fn decompressed(attributes: i16, bytes: &[u8]) -> Result<Option<Vec<u8>>> {
    match attributes & CODEC {
        0 => Ok(None),
        1 => read("gzip", flate2::read::MultiGzDecoder::new(bytes)).map(Some),
        2 => snappy(bytes).map(Some),
        3 => read("LZ4", lz4_flex::frame::FrameDecoder::new(bytes)).map(Some),
        4 => {
            let frame = ruzstd::decoding::StreamingDecoder::new(bytes)
                .map_err(|failed| unread("zstd", failed))?;
            read("zstd", frame).map(Some)
        }
        other => Err(protocol_error(format!(
            "a batch compressed as {other}, which Kafka does not number"
        ))),
    }
}

/// Everything `decoder` makes, never holding more than one byte past the
/// most.
fn read(codec: &str, decoder: impl Read) -> Result<Vec<u8>> {
    let most = u64::try_from(MAX_MESSAGE).unwrap_or(u64::MAX);
    let mut made = Vec::new();
    decoder
        .take(most.saturating_add(1))
        .read_to_end(&mut made)
        .map_err(|failed| unread(codec, failed))?;
    within(made.len())?;
    Ok(made)
}

/// Snappy: the Java client's blocks, or one bare one.
fn snappy(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut made = Vec::new();
    let Some(framed) = bytes.strip_prefix(FRAMED_SNAPPY) else {
        block(bytes, &mut made)?;
        return Ok(made);
    };
    let mut blocks = Cursor::new(framed);
    blocks.skip(SNAPPY_VERSIONS)?;
    while !blocks.is_empty() {
        let length: usize = fitting(blocks.i32_be()?, "a Snappy block of a negative length")?;
        block(blocks.take(length)?, &mut made)?;
    }
    Ok(made)
}

/// One Snappy block after what `made` holds: the length it claims is held
/// to the most before room is made for it.
fn block(bytes: &[u8], made: &mut Vec<u8>) -> Result<()> {
    let claimed = snap::raw::decompress_len(bytes).map_err(|failed| unread("Snappy", failed))?;
    within(made.len().saturating_add(claimed))?;
    let decoded = snap::raw::Decoder::new()
        .decompress_vec(bytes)
        .map_err(|failed| unread("Snappy", failed))?;
    made.extend_from_slice(&decoded);
    Ok(())
}

fn within(size: usize) -> Result<()> {
    net::ceiling::within(size, MAX_MESSAGE, "Xmip decompresses of one batch")?;
    Ok(())
}

fn unread(codec: &str, failed: impl Display) -> transport::TransportError {
    protocol_error(format!(
        "a batch that is not the {codec} it says it is: {failed}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use codec::writer::ByteWriter;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use ruzstd::encoding::{CompressionLevel, compress_to_vec};
    use std::io::Write;

    fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(bytes).expect("written");
        encoder.finish().expect("finished")
    }

    fn lz4(bytes: &[u8]) -> Vec<u8> {
        let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
        encoder.write_all(bytes).expect("written");
        encoder.finish().expect("finished")
    }

    fn bare(bytes: &[u8]) -> Vec<u8> {
        snap::raw::Encoder::new()
            .compress_vec(bytes)
            .expect("compressed")
    }

    fn framed(blocks: &[&[u8]]) -> Vec<u8> {
        let mut out = FRAMED_SNAPPY.to_vec();
        out.i32_be(1).i32_be(1);
        for block in blocks {
            let block = bare(block);
            out.i32_be(i32::try_from(block.len()).expect("short"))
                .bytes(&block);
        }
        out
    }

    #[test]
    fn every_codec_kafka_numbers_is_read() {
        let bytes = b"records records records".as_slice();
        let zstd = compress_to_vec(bytes, CompressionLevel::Fastest);
        let blocks = framed(&[b"records records ", b"records"]);
        // A transaction's bit beside the codec's changes nothing.
        for (codec, compressed) in [
            (1, gzip(bytes)),
            (2, bare(bytes)),
            (2, blocks),
            (3, lz4(bytes)),
            (0x10 | 4, zstd),
        ] {
            let made = decompressed(codec, &compressed).expect("read");
            assert_eq!(made.as_deref(), Some(bytes), "codec {codec}");
        }
        assert_eq!(decompressed(0, bytes).expect("as it stands"), None);
    }

    #[test]
    fn bytes_that_are_not_what_their_batch_says_are_refused() {
        for codec in 1..=7 {
            let refused = decompressed(codec, b"no codec wrote this").expect_err("refused");
            assert!(!refused.retryable, "codec {codec}: {refused}");
        }
        let mut negative = framed(&[]);
        negative.i32_be(-1);
        let refused = decompressed(2, &negative).expect_err("negative");
        assert!(refused.message.contains("negative length"), "{refused}");
    }

    #[test]
    fn a_batch_that_decompresses_past_the_most_is_refused() {
        let bomb = gzip(&vec![0; MAX_MESSAGE + 1]);
        let refused = decompressed(1, &bomb).expect_err("a bomb");
        assert!(refused.message.contains("decompresses"), "{refused}");
        // A Snappy block claiming 4 GiB less one: refused by its claim.
        let refused = decompressed(2, b"\xff\xff\xff\xff\x0f").expect_err("a claim");
        assert!(refused.message.contains("decompresses"), "{refused}");
    }
}
