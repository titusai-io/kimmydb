//! The source of this crate, for the tests that read it.

use std::path::{Path, PathBuf};

/// Every `.rs` file under `src`, at any depth, in order: a guard that read only the top level would not see a module
/// that has a directory.
pub(crate) fn all() -> Vec<PathBuf> {
    under(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"))
}

/// The same of any directory.
pub(crate) fn under(dir: &Path) -> Vec<PathBuf> {
    fn read(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                read(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                out.push(path);
            }
        }
    }
    let mut out = Vec::new();
    read(dir, &mut out);
    out.sort();
    out
}

#[test]
fn a_file_in_a_directory_is_read() {
    let read = all();
    assert!(read.iter().any(|path| path.ends_with("src/engine.rs")), "{read:?}");
    assert!(read.iter().any(|path| path.ends_with("src/capture/txn.rs")), "{read:?}");
}
