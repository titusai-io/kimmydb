use proptest::prelude::*;
use xxhash_rust::xxh3::xxh3_64;

use super::super::frame::{
    FrameHeader, HEADER, Header, encode, encoded, padded, read_header, read_payload,
};
use super::super::segment::{First, SegmentHeader, SegmentName};
use super::*;

const RUN: RunId = RunId(*b"run-of-this-test");

fn frame(lsn: u64, durable: u64, payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0xEE; padded(payload.len() as u64) as usize];
    encode(&RUN, lsn, durable, 3, payload, &mut bytes);
    bytes
}

fn header_of(bytes: &[u8]) -> FrameHeader {
    match read_header(bytes, &RUN) {
        Header::Frame(header) => header,
        other => panic!("{other:?}"),
    }
}

/// The payload of the frame, if all of it checks out.
fn whole(bytes: &[u8]) -> Option<&[u8]> {
    match read_header(bytes, &RUN) {
        Header::Frame(header) => read_payload(&header, bytes),
        _ => None,
    }
}

/// The layout is what is on the disk of a node that was not stopped cleanly, so it is held to
/// the bytes and not to the encoder.
#[test]
fn a_frame_is_laid_out_as_the_format_says() {
    let bytes = frame(0x0102, 0x0101, b"payload");
    assert_eq!(bytes.len(), BLOCK);
    assert_eq!(&bytes[0..8], b"KWLF\x01\x00\x00\x00");
    assert_eq!(&bytes[8..24], &RUN.0);
    assert_eq!(&bytes[24..32], &[2, 1, 0, 0, 0, 0, 0, 0]);
    assert_eq!(&bytes[32..40], &[1, 1, 0, 0, 0, 0, 0, 0]);
    assert_eq!(&bytes[40..44], &[3, 0, 0, 0]);
    assert_eq!(&bytes[44..48], &[7, 0, 0, 0]);
    assert_eq!(&bytes[48..56], &xxh3_64(&bytes[..48]).to_le_bytes());
    assert_eq!(&bytes[56..63], b"payload");
    assert_eq!(&bytes[63..71], &xxh3_64(&bytes[..63]).to_le_bytes());
    assert!(bytes[71..].iter().all(|b| *b == 0));
    let header = FrameHeader { lsn: 0x0102, durable_through: 0x0101, items: 3, length: 7 };
    assert_eq!(header_of(&bytes), header);
    assert_eq!(whole(&bytes), Some(&b"payload"[..]));
}

#[test]
fn a_frame_takes_whole_blocks() {
    let overhead = encoded(0) as usize;
    for (payload, blocks) in
        [(0, 1), (BLOCK - overhead, 1), (BLOCK - overhead + 1, 2), (2 * BLOCK - overhead, 2)]
    {
        let bytes = frame(1, 0, &vec![7; payload]);
        assert_eq!(bytes.len(), blocks * BLOCK);
        assert_eq!(whole(&bytes), Some(&vec![7; payload][..]));
    }
}

/// Each bit of the frame is under a checksum. Each bit of the padding is not looked at: a commit
/// that is whole is not given up for it.
#[test]
fn a_frame_with_any_one_bit_flipped_does_not_check_out() {
    let good = frame(9, 8, b"a small payload");
    let end = encoded(15) as usize;
    for bit in 0..good.len() * 8 {
        let mut bytes = good.clone();
        bytes[bit / 8] ^= 1 << (bit % 8);
        if bit / 8 < end {
            assert_eq!(whole(&bytes), None, "bit {bit}");
        } else {
            assert_eq!(whole(&bytes), Some(&b"a small payload"[..]), "bit {bit}");
        }
        // It is still seen that a frame was there.
        if bit / 8 < HEADER {
            assert!(matches!(read_header(&bytes, &RUN), Header::Broken { .. }), "bit {bit}");
        }
    }
}

#[test]
fn a_frame_of_another_run_is_none_of_this_one() {
    let bytes = frame(9, 8, b"payload");
    assert_eq!(read_header(&bytes, &RunId(*b"another-run-here")), Header::Nothing);
}

/// `bytes` with a header checksum that is right for what the header says.
fn resealed(mut bytes: Vec<u8>) -> Vec<u8> {
    let sum = xxh3_64(&bytes[..48]);
    bytes[48..56].copy_from_slice(&sum.to_le_bytes());
    bytes
}

#[test]
fn an_unknown_format_or_flag_is_told_from_damage() {
    let mut bytes = frame(9, 8, b"payload");
    bytes[4] = 2;
    assert!(matches!(read_header(&bytes, &RUN), Header::Broken { .. }));
    assert_eq!(read_header(&resealed(bytes), &RUN), Header::UnknownFormat(2));
    let mut bytes = frame(9, 8, b"payload");
    bytes[7] = 0x80;
    assert_eq!(read_header(&resealed(bytes), &RUN), Header::UnknownFlags(0x8000));
}

/// A frame cannot say that it was durable before it was written. Taken at its word, it would
/// make the log damaged at a commit that never was.
#[test]
fn a_frame_that_calls_itself_durable_does_not_check_out() {
    assert_eq!(read_header(&frame(9, 9, b"payload"), &RUN), Header::Broken { lsn: 9 });
}

#[test]
fn a_run_id_has_no_text() {
    assert_eq!(format!("{RUN:?}"), "RunId(..)");
}

#[test]
fn a_segments_file_name_is_read_back_and_no_other_is() {
    let name = SegmentName { ring: 12, slot: 3 };
    assert_eq!(name.file(), "00000012-003.wal");
    assert_eq!(SegmentName::parse("00000012-003.wal"), Some((name, true)));
    assert_eq!(SegmentName::parse("00000012-003.wal.new"), Some((name, false)));
    for other in ["", "db", "12-3.wal", "00000012-003", "00000012-+03.wal", "00000012-003.wal.old"]
    {
        assert_eq!(SegmentName::parse(other), None, "{other}");
    }
}

proptest! {
    /// Any bytes, with the magic, the run and the checksum right or not: no panic, and never a
    /// payload that is not under its checksum.
    #[test]
    fn hostile_bytes_are_read_without_harm(
        mut bytes in proptest::collection::vec(any::<u8>(), 0..300),
        begins_right in any::<bool>(),
        length in prop_oneof![0u32..300, any::<u32>()],
    ) {
        if begins_right && bytes.len() >= HEADER {
            bytes[0..8].copy_from_slice(b"KWLF\x01\x00\x00\x00");
            bytes[8..24].copy_from_slice(&RUN.0);
            bytes[32..40].fill(0);
            bytes[44..48].copy_from_slice(&length.to_le_bytes());
            bytes = resealed(bytes);
            let end = HEADER + length as usize;
            if end + 8 <= bytes.len() {
                prop_assert_eq!(whole(&bytes), None);
                let sum = xxh3_64(&bytes[..end]);
                bytes[end..end + 8].copy_from_slice(&sum.to_le_bytes());
                prop_assert_eq!(whole(&bytes), Some(&bytes[HEADER..end]));
            }
        }
        if let Some(payload) = whole(&bytes) {
            prop_assert!(payload.len() + 64 <= bytes.len());
        }
        let _ = SegmentHeader::decode(&bytes);
    }

    #[test]
    fn a_frame_comes_back_as_it_was_written(
        payload in proptest::collection::vec(any::<u8>(), 0..10_000),
        durable in 0u64..u64::MAX,
    ) {
        let bytes = frame(durable + 1, durable, &payload);
        prop_assert_eq!(bytes.len() % BLOCK, 0);
        prop_assert_eq!(whole(&bytes), Some(&payload[..]));
    }
}

#[test]
fn a_segments_header_is_read_back_and_any_bit_of_it_counts() {
    let header = SegmentHeader::first_of_run(STORE, RUN, 17, &SMALL).numbered(5, 40);
    let mut good = vec![0xEE; BLOCK];
    header.encode(&mut good);
    assert_eq!(SegmentHeader::decode(&good), First::Header(header));
    for bit in 0..76 * 8 {
        let mut bytes = good.clone();
        bytes[bit / 8] ^= 1 << (bit % 8);
        assert_eq!(SegmentHeader::decode(&bytes), First::Unreadable, "bit {bit}");
    }
}
