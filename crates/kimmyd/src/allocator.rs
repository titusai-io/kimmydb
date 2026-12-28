//! Global allocator startup configuration for `kimmyd` ([ADR-288](../../../docs/decisions.md)).
//!
//! `kimmyd` uses mimalloc as its `#[global_allocator]` (ADR-117). In mimalloc 3.x,
//! `mi_option_allow_thp` defaults to `1` on Linux, which leaves Transparent Huge Pages
//! enabled for the process and issues `madvise(..., MADV_HUGEPAGE)` on large arena
//! mappings. Under Linux's `khugepaged`, purged allocator holes inside those mappings
//! are later collapsed back into 2 MiB anonymous huge pages, inflating idle RSS by
//! 80–320 MiB with no measurable throughput benefit on KimmyDB workloads.
//!
//! This module sets mimalloc's default for `mi_option_allow_thp` to `0` **before**
//! mimalloc's own process-init constructor (`_mi_auto_process_init`) runs, while
//! leaving the option uninitialized so an explicit `MIMALLOC_ALLOW_THP` environment
//! variable (`1`, `true`, `yes`, `on`, etc.) still overrides it.

use core::ffi::{c_int, c_long};

use anyhow::Context;

/// Enum discriminant of `mi_option_allow_thp` in mimalloc 3.3.2 (`include/mimalloc.h`).
///
/// `libmimalloc-sys` compiles `static.c` (exporting `mi_option_set_default`)
/// unconditionally, but does not expose a Rust constant for `mi_option_allow_thp`.
/// Mimalloc preserves `mi_option_t` indices across releases by keeping deprecated
/// slots in place, and `tests/mimalloc_thp.rs` asserts this exact index against
/// `MIMALLOC_VERBOSE=1` output so any future ABI shift fails CI immediately.
pub(crate) const MI_OPTION_ALLOW_THP: c_int = 43;

unsafe extern "C" {
    fn mi_option_set_default(option: c_int, value: c_long);
    fn mi_collect(force: bool);
}

/// Gives the memory that is freed back to the system now. mimalloc keeps it for a second and gives it back when the
/// thread that freed it allocates again, which on a small member is too late for a write of a wide document (ADR-318).
pub(crate) fn give_back() {
    // SAFETY: it frees what no one holds, and may be called at any time from any thread.
    unsafe { mi_collect(true) }
}

/// [`give_back`], if this process holds more than half of the `memory` bytes that it may have. With less there is room for
/// a write beside what is kept, and to give it back takes a thousand times as long as to ask. Whether it did.
pub(crate) fn give_back_if_half_full(memory: u64) -> bool {
    let full = kimmy_api::metrics::ProcessMemory::read().resident_bytes > memory / 2;
    if full {
        give_back();
    }
    full
}

/// Runs `work` on a thread that ends with it, for what allocates much that outlives it.
///
/// A page of the allocator belongs to a thread, and what others free in it is free for others only when that thread
/// allocates again or ends. The open of a store fills the page cache, all of it after an unclean stop, and the thread that
/// starts the member then waits until the member stops. On that thread the open left a member twice its page cache: what
/// was read later came on top of the pages that made room for it.
pub(crate) fn on_a_thread_that_ends<T: Send>(work: impl FnOnce() -> T + Send) -> anyhow::Result<T> {
    // As much stack as the thread that starts the member has.
    let thread = std::thread::Builder::new().name("store-open".into()).stack_size(8 << 20);
    std::thread::scope(|scope| {
        // UNSUPERVISED: it ends within this call, which joins it and passes its panic on to the caller.
        let ran = thread.spawn_scoped(scope, work);
        let done = ran.context("starting the thread that opens the database")?.join();
        Ok(done.unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
    })
}

/// Sets mimalloc's default for `mi_option_allow_thp` to `0` (disabled).
///
/// In mimalloc's `src/options.c`, `mi_option_set_default` only writes
/// `mi_options[option].value = value` when `desc->init != MI_OPTION_INITIALIZED`:
/// - Called before `_mi_auto_process_init`: `desc->init` remains `MI_OPTION_UNINIT`,
///   so `_mi_options_init` still reads `MIMALLOC_ALLOW_THP` from the environment.
///   When unset, the default stays `0` and `_mi_prim_mem_init` invokes
///   `prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0)` on Linux before the first OS mapping.
///   When explicitly set (e.g. `MIMALLOC_ALLOW_THP=1`), mimalloc applies the
///   operator's value and marks `desc->init = MI_OPTION_INITIALIZED`.
/// - Called after `_mi_auto_process_init`: no-op if `MIMALLOC_ALLOW_THP` was set
///   (`MI_OPTION_INITIALIZED`), and idempotent (`0`) otherwise.
extern "C" fn disable_thp_by_default() {
    // SAFETY: `MI_OPTION_ALLOW_THP` (43) is a valid `mi_option_t` index in the
    // linked mimalloc 3.3.2 static library. `mi_option_set_default` performs only
    // a bounds-checked write into mimalloc's static `mi_options` table — no
    // allocations, no TLS, no locks, and no libc calls — so it is sound to invoke
    // from an early `.init_array` constructor before `_mi_auto_process_init`.
    unsafe {
        mi_option_set_default(MI_OPTION_ALLOW_THP, 0);
    }
}

// On Linux ELF, mimalloc registers `_mi_auto_process_init` via
// `__attribute__((constructor))` under GCC (plain `.init_array`, running after
// every numbered priority) and `__attribute__((constructor(101)))` under Clang
// (`.init_array.00101`). Placing this constructor in `.init_array.00100` orders
// it strictly before mimalloc's constructor under both compilers and under both
// glibc and static musl (which executes `.init_array` but not `.preinit_array`).
#[cfg(target_os = "linux")]
#[used]
#[unsafe(link_section = ".init_array.00100")]
static DISABLE_THP_DEFAULT_INIT: extern "C" fn() = disable_thp_by_default;

/// Ensures `mi_option_allow_thp` defaults to `0` on targets without the Linux
/// `.init_array.00100` constructor (and acts as an idempotent fallback on Linux).
pub(crate) fn ensure_thp_default() {
    disable_thp_by_default();
}

#[cfg(test)]
mod tests {
    use super::*;

    unsafe extern "C" {
        fn mi_option_get(option: c_int) -> c_long;
    }

    /// Held by a test that looks at the memory of the process.
    #[cfg(target_os = "linux")]
    static ALONE: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// The anonymous memory of this process, in bytes.
    #[cfg(target_os = "linux")]
    fn held() -> usize {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find(|line| line.starts_with("RssAnon:")).unwrap();
        line.split_whitespace().nth(1).unwrap().parse::<usize>().unwrap() * 1024
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn what_was_freed_is_given_back_at_once() {
        const MIB: usize = 1 << 20;
        let _alone = ALONE.lock();
        let blocks: Vec<Vec<u8>> = (0..192 * 1024).map(|_| vec![1; 1024]).collect();
        let full = held();
        drop(blocks);
        assert!(!give_back_if_half_full(u64::MAX), "it holds less than half of that");
        assert!(give_back_if_half_full(64 << 10));
        let after = held();
        assert!(after + 128 * MIB < full, "{after} bytes of {full} after 192 MiB were freed");
    }

    /// What the open leaves in the page cache is evicted by the threads that read, while the thread that started the
    /// member waits. Were the pages of that memory its own, they would stay.
    #[cfg(target_os = "linux")]
    #[test]
    fn what_a_thread_that_ended_left_is_given_back_by_the_one_that_frees_it() {
        const MIB: usize = 1 << 20;
        let _alone = ALONE.lock();
        let (left, taken) = std::sync::mpsc::channel();
        let (stop, stopped) = std::sync::mpsc::channel::<()>();
        let starts = std::thread::spawn(move || {
            let kept = on_a_thread_that_ends(|| {
                // As the open does, it frees some of what it filled the cache with.
                let blocks: Vec<Vec<u8>> = (0..96 * 1024).map(|_| vec![1; 4112]).collect();
                blocks.into_iter().step_by(2).collect::<Vec<_>>()
            });
            left.send(kept.unwrap()).unwrap();
            stopped.recv().unwrap_err();
        });
        let kept = taken.recv().unwrap();
        let full = held();
        drop(kept);
        give_back();
        let after = held();
        drop(stop);
        starts.join().unwrap();
        assert!(after + 128 * MIB < full, "{after} bytes of {full} after 192 MiB were freed");
    }

    #[test]
    fn a_panic_on_the_thread_reaches_who_waits_for_it() {
        let panicked = std::panic::catch_unwind(|| {
            on_a_thread_that_ends(|| -> () { std::panic::panic_any("the open broke") })
        });
        assert_eq!(panicked.unwrap_err().downcast_ref::<&str>(), Some(&"the open broke"));
    }

    #[test]
    fn allow_thp_defaults_to_disabled_in_kimmyd_binary() {
        // Only assert the default when the caller did not explicitly override it.
        if std::env::var_os("MIMALLOC_ALLOW_THP").is_some()
            || std::env::var_os("mimalloc_allow_thp").is_some()
        {
            return;
        }

        // On Linux, `.init_array.00100` must already have set the default before
        // `main()` and before mimalloc initialized. On non-Linux targets there is
        // no pre-main constructor, so `main()` invokes `ensure_thp_default()`.
        #[cfg(not(target_os = "linux"))]
        ensure_thp_default();

        // SAFETY: `MI_OPTION_ALLOW_THP` is a valid `mi_option_t` index.
        let value = unsafe { mi_option_get(MI_OPTION_ALLOW_THP) };
        assert_eq!(value, 0, "mi_option_allow_thp must default to 0");

        #[cfg(target_os = "linux")]
        {
            // Confirm mimalloc's `_mi_prim_mem_init` observed `allow_thp == 0`
            // during pre-main initialization and disabled THP on this process.
            // SAFETY: `prctl(PR_GET_THP_DISABLE, 0, 0, 0, 0)` is a read-only
            // query taking no pointers; variadic args are passed as `c_ulong`.
            let thp_disable = unsafe {
                libc::prctl(
                    libc::PR_GET_THP_DISABLE,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                )
            };
            assert_eq!(
                thp_disable, 1,
                "expected PR_GET_THP_DISABLE == 1 after pre-main mimalloc init"
            );
        }
    }
}
