// A commit log (`kimmy.wal`) read and damaged in place, for the `redb_damage` example. The tests of the storage engine take this
// file in too, and hold it to the logs that the engine writes.

/// One file of the ring: its header, and the frames of the log's run in it.
#[derive(Debug)]
pub struct Segment {
    pub path: std::path::PathBuf,
    /// The segment's place in the run, from 1. 0 with a header that does not check out.
    pub number: u64,
    /// The first commit in it, or 0 while the run has not used it.
    pub first_lsn: u64,
    pub header_valid: bool,
    pub frames: Vec<Frame>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    pub lsn: u64,
    pub offset: u64,
    /// Bytes of its payload.
    pub length: u64,
    pub valid: bool,
}

const BLOCK: usize = 4096;
const SEGMENT_CHECKED: usize = 68;
const FRAME_HEADER: usize = 56;

fn number(bytes: &[u8], at: usize, len: usize) -> u64 {
    bytes[at..at + len].iter().rev().fold(0, |n, byte| n << 8 | u64::from(*byte))
}

fn sum_is_right(bytes: &[u8], checked: usize) -> bool {
    xxhash_rust::xxh3::xxh3_64(&bytes[..checked]) == number(bytes, checked, 8)
}

/// Read the files of the log at `dir`, in the order in which its last run used them.
pub fn read_log(dir: &std::path::Path) -> Result<Vec<Segment>, String> {
    let failed = |e: std::io::Error| format!("{}: {e}", dir.display());
    let mut segments = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(failed)? {
        let path = entry.map_err(failed)?.path();
        if path.extension().is_none_or(|extension| extension != "wal") {
            continue;
        }
        let bytes = std::fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        if bytes.len() < BLOCK || &bytes[..4] != b"KWLS" {
            return Err(format!("{} is not a file of a commit log", path.display()));
        }
        let mut frames = Vec::new();
        let mut at = BLOCK;
        while at + FRAME_HEADER <= bytes.len() {
            let frame = &bytes[at..];
            // The header names the run in the same bytes as the frame does, 16 bytes further on.
            if &frame[..4] != b"KWLF" || frame[8..24] != bytes[24..40] {
                break;
            }
            let length = number(frame, 44, 4);
            let end = FRAME_HEADER + length as usize;
            let whole = sum_is_right(frame, 48) && end + 8 <= frame.len();
            frames.push(Frame {
                lsn: number(frame, 24, 8),
                offset: at as u64,
                length,
                valid: whole && sum_is_right(frame, end),
            });
            if !whole {
                break;
            }
            at += (end + 8).next_multiple_of(BLOCK);
        }
        let header_valid = sum_is_right(&bytes, SEGMENT_CHECKED);
        segments.push(Segment {
            number: if header_valid { number(&bytes, 40, 8) } else { 0 },
            first_lsn: number(&bytes, 48, 8),
            header_valid,
            frames,
            path,
        });
    }
    if segments.is_empty() {
        return Err(format!("{} holds no commit log", dir.display()));
    }
    segments.sort_by_key(|s| (s.number, s.path.clone()));
    Ok(segments)
}

/// The frame of commit `lsn` and the file it is in; of the newest commit with `None`.
pub fn frame_of(
    segments: &[Segment],
    lsn: Option<u64>,
) -> Result<(&std::path::Path, Frame), String> {
    let mut frames = segments.iter().flat_map(|s| s.frames.iter().map(|f| (s.path.as_path(), *f)));
    match lsn {
        Some(lsn) => frames.find(|(_, f)| f.lsn == lsn).ok_or(format!("no frame of commit {lsn}")),
        None => frames.max_by_key(|(_, f)| f.lsn).ok_or("the log holds no frame".into()),
    }
}

/// Flip the lowest bit of the byte at `offset`, and leave every checksum as it was.
pub fn flip(path: &std::path::Path, offset: u64) -> Result<(), String> {
    use std::io::{Read, Seek, SeekFrom, Write};
    let flipped = || -> std::io::Result<()> {
        let mut file = std::fs::OpenOptions::new().read(true).write(true).open(path)?;
        let mut byte = [0];
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut byte)?;
        byte[0] ^= 1;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(&byte)?;
        file.sync_all()
    };
    flipped().map_err(|e| format!("{}: {e}", path.display()))
}

/// Damage the payload of a frame. Its header still says which commit it was.
pub fn damage_frame(path: &std::path::Path, frame: Frame) -> Result<(), String> {
    flip(path, frame.offset + FRAME_HEADER as u64)
}
