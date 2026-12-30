//! How much of an answer or of an event the system keeps for a client that does not read it
//! (ADR-333).
//!
//! What the member writes to a connection is copied to the system, up to 4 MiB for each on Linux.
//! It counts to the memory of the member, and no account of the member sees it. With a hundred
//! connections whose clients do not read that was 400 MiB. What is on its way to a client that
//! does read is not bounded here, so nothing is slower for it.

use crate::aggmem::Memory;

/// Never less than one piece of an answer.
const LEAST: usize = 64 * 1024;

/// What Linux keeps at the most for one connection as it is configured by default (`tcp_wmem`).
/// From there on the bound would change nothing.
const OF_THE_SYSTEM: usize = 4 * 1024 * 1024;

/// What one connection may have that is not on its way yet: a 512th of what the pages of
/// documents may take together (ADR-322), 336 KiB with 1 GiB of memory.
pub fn of(memory: &Memory, page_cache: u64) -> usize {
    let pages = crate::aggmem::merge_state_share(memory, page_cache) / 2 * 3;
    (pages / 512).max(LEAST)
}

/// Hold every connection that `listener` accepts from now on to `bytes`. A bound that the system
/// has by itself is left to it.
#[cfg(target_os = "linux")]
pub fn bound(listener: &impl std::os::fd::AsRawFd, bytes: usize) -> std::io::Result<()> {
    if bytes >= OF_THE_SYSTEM {
        return Ok(());
    }
    let bytes = libc::c_int::try_from(bytes).unwrap_or(libc::c_int::MAX);
    // SAFETY: the option takes a pointer to an int and its size, and the listener is open while it
    // is borrowed. The system copies the value.
    let set = unsafe {
        libc::setsockopt(
            listener.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_NOTSENT_LOWAT,
            (&raw const bytes).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if set == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
}

#[cfg(not(target_os = "linux"))]
pub fn bound<L>(_listener: &L, _bytes: usize) -> std::io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::{ErrorKind, Read, Write};
    use std::net::{TcpListener, TcpStream};

    use super::*;

    #[test]
    fn the_bound_follows_the_memory_until_the_system_has_a_lower_one() {
        let of_gib = |gib: u64| {
            let bytes = gib << 30;
            let memory = Memory { bytes, origin: crate::aggmem::Origin::Ram };
            of(&memory, bytes / 4)
        };
        assert_eq!(of_gib(0), LEAST);
        assert!((300 << 10..400 << 10).contains(&of_gib(1)), "{}", of_gib(1));
        assert!(of_gib(4) > 4 * of_gib(1));
        assert!(of_gib(64) > OF_THE_SYSTEM);
    }

    /// What the member can write to a client that does not read, and that a client gets all of it.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_system_keeps_no_more_than_the_bound_for_a_client_that_does_not_read() {
        let taken = |bound_to: usize| {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            bound(&listener, bound_to).unwrap();
            let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (mut member, _) = listener.accept().unwrap();
            member.set_nonblocking(true).unwrap();
            let (event, mut taken, mut idle) = (vec![7u8; 1 << 20], 0, 0);
            while idle < 20 {
                match member.write(&event) {
                    Ok(bytes) => (taken, idle) = (taken + bytes, 0),
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        idle += 1;
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Err(e) => panic!("{e}"),
                }
            }
            drop(member);
            let mut read = Vec::new();
            client.read_to_end(&mut read).unwrap();
            assert_eq!(read.len(), taken);
            taken
        };
        let (with, without) = (taken(LEAST), taken(OF_THE_SYSTEM));
        assert!(with < 1 << 20, "{with} bytes");
        assert!(without > 2 * with, "{without} bytes without the bound, {with} with it");
    }
}
