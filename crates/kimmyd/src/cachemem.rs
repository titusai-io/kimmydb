//! The sizes of the two caches, derived from the memory kimmyd runs under (ADR-316).
//!
//! `storage.cache_bytes` and `vector.index_cache.max_bytes` were 256 and 512 MiB whatever the machine had, so a member with
//! 64 GiB left most of it unused. Unset, each is now an eighth of what the process may use, found as for the aggregations
//! ([`crate::aggmem`]), and never less than it was. An explicit setting always wins, also one that equals the old default.
//!
//! **An eighth, because of what else a member takes.** A page takes 1.25 times its size in memory, aggregations a tenth, and up
//! to 256 MiB are held for the database file ([`held_for_the_file`]). With that a member of 3 GiB or more promises 38 to 51 %
//! of its memory. A rebuild of a graph as large as its whole cache can take 16 % more, and
//! the rest is for requests and the allocator. Under 3 GiB the two floors are what counts.

use std::fmt;

use crate::aggmem::Memory;

/// The part of the memory that each cache may take, and what is held for the database file.
const SHARE: u64 = 8;

/// The least the page cache is where nothing is set.
pub const LEAST_PAGES: u64 = 256 * 1024 * 1024;

/// The least the cache of the vector graphs is where nothing is set.
pub const LEAST_GRAPHS: u64 = kimmy_vector::DEFAULT_INDEX_CACHE_BYTES;

/// The most of the database file that is held in memory until a checkpoint is durable, beside the page cache. The shares of
/// what the store leaves count with it on every member, also where [`held_for_the_file`] is less: what that frees stays free.
pub const HELD_FOR_THE_FILE: u64 = 256 * 1024 * 1024;

/// The least that may be held for it: a checkpoint has a quarter of it to write, and one of a few pages would follow another.
const LEAST_HELD: u64 = 32 * 1024 * 1024;

/// How much of the database file a member with `memory` holds in memory until a checkpoint is durable (ADR-334): an eighth
/// of that, as each cache, and [`HELD_FOR_THE_FILE`] at most, which is from 2 GiB up.
pub fn held_for_the_file(memory: &Memory) -> u64 {
    (memory.bytes / SHARE).clamp(LEAST_HELD, HELD_FOR_THE_FILE)
}

/// Where the size of a cache came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    /// Set by the operator.
    Explicit,
    /// An eighth of the memory the process may use.
    Share(Memory),
    /// The least there is by default: an eighth of the memory would be less.
    Least(Memory),
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Source::Explicit => f.write_str("set explicitly"),
            Source::Share(m) => write!(f, "an eighth of {} of {} bytes", m.origin, m.bytes),
            Source::Least(m) => write!(
                f,
                "the least by default, more than an eighth of {} of {} bytes",
                m.origin, m.bytes
            ),
        }
    }
}

/// The size of one cache, and where it came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Size {
    pub bytes: u64,
    pub source: Source,
}

impl Size {
    fn of(set: Option<u64>, least: u64, memory: &Memory) -> Self {
        let share = memory.bytes / SHARE;
        match set {
            Some(bytes) => Size { bytes, source: Source::Explicit },
            None if share < least => Size { bytes: least, source: Source::Least(memory.clone()) },
            None => Size { bytes: share, source: Source::Share(memory.clone()) },
        }
    }
}

/// The sizes of both caches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Caches {
    /// The storage engine's page cache, `storage.cache_bytes`.
    pub pages: Size,
    /// The graphs of the vector collections, `vector.index_cache.max_bytes`.
    pub graphs: Size,
}

impl Caches {
    /// What the operator set (`None` is unset), and the rest from the memory the process runs under.
    pub fn resolve(pages: Option<u64>, graphs: Option<u64>, memory: &Memory) -> Self {
        Caches {
            pages: Size::of(pages, LEAST_PAGES, memory),
            graphs: Size::of(graphs, LEAST_GRAPHS, memory),
        }
    }

    /// The line at the start and of `check-config`.
    pub fn describe(&self) -> String {
        let bound = if self.graphs.bytes == 0 { " (no bound)" } else { "" };
        format!(
            "caches: storage.cache_bytes {} ({}), vector.index_cache.max_bytes {}{bound} ({})",
            self.pages.bytes, self.pages.source, self.graphs.bytes, self.graphs.source
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggmem::Origin;

    const MIB: u64 = 1 << 20;

    fn mib(of: u64) -> Memory {
        Memory { bytes: of * MIB, origin: Origin::Ram }
    }

    #[test]
    fn unset_each_cache_is_an_eighth_of_the_memory_and_never_less_than_before() {
        // MiB of memory, and of each cache.
        for (memory, pages, graphs) in [
            (512, 256, 512),
            (1_024, 256, 512),
            (2_048, 256, 512),
            (3_072, 384, 512),
            (4_096, 512, 512),
            (8_192, 1_024, 1_024),
            (65_536, 8_192, 8_192),
            (524_288, 65_536, 65_536),
        ] {
            let caches = Caches::resolve(None, None, &mib(memory));
            assert_eq!(caches.pages.bytes, pages * MIB, "of {memory} MiB");
            assert_eq!(caches.graphs.bytes, graphs * MIB, "of {memory} MiB");
        }
    }

    #[test]
    fn what_is_held_for_the_database_file_follows_the_memory_up_to_256_mib() {
        for (memory, held) in
            [(128, 32), (512, 64), (1_024, 128), (1_536, 192), (2_048, 256), (65_536, 256)]
        {
            assert_eq!(held_for_the_file(&mib(memory)), held * MIB, "of {memory} MiB");
        }
        assert_eq!(HELD_FOR_THE_FILE, 256 * MIB, "what the shares count with");
    }

    /// What the defaults promise together: a page takes 1.25 times its size, and some of the database file is held.
    fn promised(memory: &Memory) -> u64 {
        let caches = Caches::resolve(None, None, memory);
        let pool = crate::aggmem::resolve(None, None, memory.clone()).pool as u64;
        caches.pages.bytes * 5 / 4 + caches.graphs.bytes + pool + held_for_the_file(memory)
    }

    #[test]
    fn the_defaults_together_leave_two_fifths_of_the_memory_from_three_gib_up() {
        for gib in 3..=512 {
            let memory = mib(gib * 1_024);
            let promised = promised(&memory);
            assert!(promised * 10 <= memory.bytes * 6, "{promised} bytes of {gib} GiB");
        }
        // Below, the floors are what counts: 1 GiB has nothing left for requests, which docs/operations.md says.
        for (memory, held) in [(1_024, 128), (1_536, 192), (2_048, 256)] {
            let memory = mib(memory);
            assert_eq!(
                promised(&memory),
                (320 + 512 + held) * MIB + memory.bytes / 10,
                "{memory:?}"
            );
        }
    }

    #[test]
    fn what_is_set_wins_whatever_it_is() {
        let memory = mib(65_536);
        for bytes in [8 * MIB, LEAST_PAGES, LEAST_GRAPHS, 100_000 * MIB] {
            let caches = Caches::resolve(Some(bytes), Some(bytes), &memory);
            let set = Size { bytes, source: Source::Explicit };
            assert_eq!(caches, Caches { pages: set.clone(), graphs: set });
        }
        // One alone leaves the other to the memory, and zero is no bound for the graphs.
        let caches = Caches::resolve(None, Some(0), &memory);
        assert_eq!((caches.pages.bytes, caches.graphs.bytes), (8_192 * MIB, 0));
        assert_eq!(caches.pages.source, Source::Share(memory));
        assert!(caches.describe().ends_with("max_bytes 0 (no bound) (set explicitly)"));
    }

    #[test]
    fn the_line_says_each_size_and_where_it_came_from() {
        let origin = Origin::Cgroup("/sys/fs/cgroup/memory.max".into());
        let memory = Memory { bytes: 3 << 30, origin };
        assert_eq!(
            Caches::resolve(None, None, &memory).describe(),
            "caches: storage.cache_bytes 402653184 (an eighth of the cgroup memory limit in \
             /sys/fs/cgroup/memory.max of 3221225472 bytes), vector.index_cache.max_bytes 536870912 (the least by \
             default, more than an eighth of the cgroup memory limit in /sys/fs/cgroup/memory.max of 3221225472 bytes)"
        );
    }
}
