//! Damage a stopped store's primary commit slot or its commit log in place, to
//! prove that a start refuses it (ADR-190's redb 4.3 addendum, ADR-305). A test
//! tool: an example, so no release builds or ships it.
//!
//! ```text
//! redb_damage <path/to/kimmy.redb> [--order N] [--invalid-checksum]
//! redb_damage <path/to/kimmy.redb> --log [--frame LSN|newest | --header FILE | --remove FILE]
//! ```
//!
//! Sets the primary slot's system-root page order to N (default 31). By
//! default it then recomputes the slot's checksum, so the damage is one only
//! redb's page-order check can refuse. With `--invalid-checksum` the checksum
//! is left stale, which redb refuses as a corrupted slot. It refuses anything
//! but a redb 4.x format-3 store, and a store another process holds, and
//! prints the slot bytes it changed.
//!
//! With `--log` it reads the commit log beside the store instead and prints each
//! file and the commits in it, and changes nothing. `--frame` then flips a bit in
//! the frame of one commit: a start refuses the store, but for the newest commit,
//! which looks like one that a crash interrupted and is left out. `--header` flips
//! a bit in the first block of a file such as `001.wal`, and `--remove` removes
//! the file: a start of a store that was not closed refuses either.

#[path = "damage.rs"]
mod damage;
#[path = "log_damage.rs"]
mod log_damage;

use std::io::{Read, Seek, SeekFrom, Write};

fn main() {
    if let Err(e) = run() {
        eprintln!("redb_damage: {e}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let mut path = None;
    let mut order = 31u8;
    let mut valid_checksum = true;
    let mut log = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--order" => {
                order = args
                    .next()
                    .and_then(|n| n.parse().ok())
                    .ok_or("--order takes a number from 0 to 31")?;
            }
            "--invalid-checksum" => valid_checksum = false,
            "--log" => log = Some(LogDamage::None),
            "--frame" | "--header" | "--remove" if log.is_some() => {
                let which = args.next().ok_or(format!("{arg} takes a value"))?;
                log = Some(match arg.as_str() {
                    "--frame" if which == "newest" => LogDamage::Frame(None),
                    "--frame" => LogDamage::Frame(Some(
                        which
                            .parse()
                            .map_err(|_| "--frame takes the number of a commit, or newest")?,
                    )),
                    "--header" => LogDamage::Header(which),
                    _ => LogDamage::Remove(which),
                });
            }
            _ if path.is_none() && !arg.starts_with('-') => path = Some(arg),
            _ => return Err(format!("unexpected argument {arg:?}")),
        }
    }
    let path = path.ok_or(
        "usage: redb_damage <kimmy.redb> [--order N] [--invalid-checksum]\n       \
         redb_damage <kimmy.redb> --log [--frame LSN|newest | --header FILE | --remove FILE]",
    )?;

    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|e| format!("{path}: {e}"))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            return Err(format!("{path} is held by another process; stop it first"));
        }
        Err(std::fs::TryLockError::Error(e)) => return Err(format!("{path}: locking: {e}")),
    }
    if let Some(damage) = log {
        return damage_the_log(&std::path::Path::new(&path).with_extension("wal"), damage);
    }
    let mut header = Vec::with_capacity(damage::HEADER_LEN);
    (&mut file)
        .take(damage::HEADER_LEN as u64)
        .read_to_end(&mut header)
        .map_err(|e| format!("{path}: {e}"))?;
    damage::primary_slot(&header)
        .map_err(|e| format!("{path} is not a store this tool knows: {e}"))?;
    let god = header[damage::GOD_BYTE];
    let change = damage::set_primary_page_order(&mut header, order, valid_checksum)
        .map_err(|e| format!("{path} is not a store this tool knows: {e}"))?;
    file.seek(SeekFrom::Start(change.offset as u64)).map_err(|e| e.to_string())?;
    file.write_all(&change.after).map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())?;

    println!("{path}");
    println!(
        "  god byte {god:#04x}: primary slot at {}, two-phase commit {}, recovery required {}",
        change.offset,
        god & damage::TWO_PHASE_COMMIT != 0,
        god & damage::RECOVERY_REQUIRED != 0
    );
    println!(
        "  system-root page order set to {order}; slot checksum {} (verifies: {})",
        if valid_checksum { "recomputed" } else { "left stale" },
        damage::slot_checksum_valid(&header, change.offset)
    );
    for (i, (b, a)) in change.before.iter().zip(&change.after).enumerate() {
        if b != a {
            println!(
                "  slot byte {i:>3} (file offset {:>3}): {b:#04x} -> {a:#04x}",
                change.offset + i
            );
        }
    }
    Ok(())
}

/// What to do to the commit log.
enum LogDamage {
    None,
    /// To the frame of this commit, or of the newest one.
    Frame(Option<u64>),
    Header(String),
    Remove(String),
}

fn damage_the_log(dir: &std::path::Path, damage: LogDamage) -> Result<(), String> {
    let segments = log_damage::read_log(dir)?;
    println!("{}", dir.display());
    for segment in &segments {
        let name = segment.path.file_name().unwrap_or_default().display();
        match (segment.header_valid, segment.frames.as_slice()) {
            (false, _) => println!("  {name}: its first block does not check out"),
            (true, []) if segment.first_lsn == 0 => {
                println!("  {name}: number {}, not used yet", segment.number);
            }
            (true, []) => {
                println!(
                    "  {name}: number {}, from commit {}, none in it",
                    segment.number, segment.first_lsn
                );
            }
            (true, frames @ [first, ..]) => println!(
                "  {name}: number {}, commits {} to {} at bytes {} to {}, {} of them damaged",
                segment.number,
                first.lsn,
                frames[frames.len() - 1].lsn,
                first.offset,
                frames[frames.len() - 1].offset,
                frames.iter().filter(|f| !f.valid).count()
            ),
        }
    }
    let named = |name: &str| {
        let found = segments.iter().find(|s| s.path.file_name().is_some_and(|n| n == name));
        found.map(|s| s.path.as_path()).ok_or(format!("the log has no file {name}"))
    };
    match damage {
        LogDamage::None => {}
        LogDamage::Frame(lsn) => {
            let (path, frame) = log_damage::frame_of(&segments, lsn)?;
            log_damage::damage_frame(path, frame)?;
            println!(
                "  damaged commit {} in {} at byte {}",
                frame.lsn,
                path.display(),
                frame.offset
            );
        }
        LogDamage::Header(name) => {
            log_damage::flip(named(&name)?, 48)?;
            println!("  damaged the first block of {name}");
        }
        LogDamage::Remove(name) => {
            std::fs::remove_file(named(&name)?).map_err(|e| format!("{name}: {e}"))?;
            println!("  removed {name}");
        }
    }
    Ok(())
}
