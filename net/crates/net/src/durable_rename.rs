//! Replace a state file so that the new one is there after a power loss.
//!
//! On POSIX that takes a rename and an fsync of the directory, which the
//! caller does. Windows has no fsync of a directory. There the rename itself
//! is written through.
//!
//! # A file that is open (Windows)
//!
//! `MoveFileExW` does not replace a file that anybody has open. Rust opens
//! files so that they may be replaced, but only the newer rename with POSIX
//! semantics makes use of that: who has the old file open keeps it, and the
//! name goes to the new one in one step. `std::fs::rename` falls back to it
//! as well, without writing through.
//!
//! A virus scanner or an indexer may open a file without allowing that. It
//! is done in a moment, so the rename is tried again for a quarter of a second.

use std::io;
use std::path::Path;

/// Atomically replace `dest` with `src`. After an error `dest` is as it was,
/// and `src` is still there.
///
/// Blocks for up to a quarter of a second on Windows if another program has
/// one of the files open. On POSIX the directory has yet to be synced.
#[cfg(not(windows))]
pub fn replace_durably(src: &Path, dest: &Path) -> io::Result<()> {
    std::fs::rename(src, dest)
}

/// Atomically replace `dest` with `src`. After an error `dest` is as it was,
/// and `src` is still there.
///
/// Blocks for up to a quarter of a second on Windows if another program has
/// one of the files open. On POSIX the directory has yet to be synced.
#[cfg(windows)]
pub fn replace_durably(src: &Path, dest: &Path) -> io::Result<()> {
    use windows::{posix_rename, write_through_rename, ERROR_ACCESS_DENIED, IN_USE};

    const TRIES: u32 = 10;
    const PAUSE: std::time::Duration = std::time::Duration::from_millis(25);

    let (from, to) = (windows::verbatim(src)?, windows::verbatim(dest)?);
    let mut tries = 1;
    loop {
        let error = match write_through_rename(&from, &to) {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        // An open file is "in use" or "access denied" here, and so is much
        // else. The second rename tells them apart. It could also replace an
        // empty directory, which the first one does not.
        let open = matches!(
            error.raw_os_error(),
            Some(ERROR_ACCESS_DENIED) | Some(IN_USE)
        );
        if !open || std::fs::symlink_metadata(dest).is_ok_and(|meta| meta.is_dir()) {
            return Err(error);
        }
        match posix_rename(src, &to) {
            Ok(()) => return Ok(()),
            Err(e) if e.raw_os_error() == Some(ERROR_ACCESS_DENIED) => return Err(error),
            // In use, or a file system without this rename.
            Err(_) if tries < TRIES => {
                tries += 1;
                std::thread::sleep(PAUSE);
            }
            Err(_) => return Err(error),
        }
    }
}

#[cfg(windows)]
mod windows {
    use std::ffi::c_void;
    use std::io;
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;
    use std::path::Path;

    pub(super) const ERROR_ACCESS_DENIED: i32 = 5;
    /// `ERROR_SHARING_VIOLATION`
    pub(super) const IN_USE: i32 = 32;

    /// `FILE_RENAME_INFO`
    #[repr(C)]
    struct RenameInfo {
        flags: u32,
        root: *mut c_void,
        /// In bytes, without the terminating NUL.
        name_len: u32,
        name: [u16; 1],
    }

    extern "system" {
        fn MoveFileExW(from: *const u16, to: *const u16, flags: u32) -> i32;
        fn SetFileInformationByHandle(
            file: *mut c_void,
            class: i32,
            info: *const c_void,
            size: u32,
        ) -> i32;
    }

    fn checked(ok: i32) -> io::Result<()> {
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// `path` in the `\\?\` form, NUL-terminated, as `std::fs` passes it on:
    /// the functions here are limited to 260 characters otherwise. `absolute`
    /// resolves `.`, `..` and `/`, which mean nothing in that form.
    pub(super) fn verbatim(path: &Path) -> io::Result<Vec<u16>> {
        let path: Vec<u16> = std::path::absolute(path)?
            .as_os_str()
            .encode_wide()
            .collect();
        let starts_with = |prefix: &str| {
            path.iter()
                .copied()
                .take(prefix.len())
                .eq(prefix.encode_utf16())
        };
        let (prefix, rest) = if starts_with(r"\\?\") {
            ("", &path[..])
        } else if starts_with(r"\\") {
            // `\\server\share` is `\\?\UNC\server\share`.
            (r"\\?\UNC", &path[1..])
        } else {
            (r"\\?\", &path[..])
        };
        Ok(prefix
            .encode_utf16()
            .chain(rest.iter().copied())
            .chain([0])
            .collect())
    }

    /// Returns once the move is on disk.
    pub(super) fn write_through_rename(from: &[u16], to: &[u16]) -> io::Result<()> {
        const MOVEFILE_REPLACE_EXISTING: u32 = 0x1;
        const MOVEFILE_WRITE_THROUGH: u32 = 0x8;
        // SAFETY: both buffers end with a NUL and outlive the call, which
        // only reads them.
        checked(unsafe {
            MoveFileExW(
                from.as_ptr(),
                to.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        })
    }

    /// The same with POSIX semantics. `MoveFileExW` writes through by opening
    /// the file with the flag for it, and so does this.
    pub(super) fn posix_rename(src: &Path, to: &[u16]) -> io::Result<()> {
        const DELETE: u32 = 0x0001_0000;
        const SYNCHRONIZE: u32 = 0x0010_0000;
        const FILE_SHARE_ALL: u32 = 0x7;
        const FILE_FLAG_WRITE_THROUGH: u32 = 0x8000_0000;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        const FILE_RENAME_INFO_EX: i32 = 22;
        const REPLACE_IF_EXISTS: u32 = 0x1;
        const POSIX_SEMANTICS: u32 = 0x2;

        let file = std::fs::OpenOptions::new()
            .access_mode(DELETE | SYNCHRONIZE)
            .share_mode(FILE_SHARE_ALL)
            .custom_flags(FILE_FLAG_WRITE_THROUGH | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(src)?;
        let name_at = std::mem::offset_of!(RenameInfo, name);
        let size = (name_at + std::mem::size_of_val(to)).max(std::mem::size_of::<RenameInfo>());
        let too_long = |_| io::Error::from(io::ErrorKind::InvalidFilename);
        let header = RenameInfo {
            flags: REPLACE_IF_EXISTS | POSIX_SEMANTICS,
            root: std::ptr::null_mut(),
            name_len: u32::try_from(std::mem::size_of_val(to) - 2).map_err(too_long)?,
            name: [0],
        };
        let size_arg = u32::try_from(size).map_err(too_long)?;
        // `u64`s, for the alignment.
        let mut buffer = vec![0u64; size.div_ceil(8)];
        let info = buffer.as_mut_ptr().cast::<RenameInfo>();
        // SAFETY: the buffer is aligned for `RenameInfo` and has room for the
        // header.
        unsafe { info.write(header) };
        // SAFETY: the buffer has room for all of `to` from `name_at` on.
        let name = unsafe { info.cast::<u8>().add(name_at).cast::<u16>() };
        // SAFETY: as above, and `to` is another allocation.
        unsafe { std::ptr::copy_nonoverlapping(to.as_ptr(), name, to.len()) };
        // SAFETY: the handle is open, and the call reads `size` bytes of the
        // buffer.
        checked(unsafe {
            SetFileInformationByHandle(
                file.as_raw_handle(),
                FILE_RENAME_INFO_EX,
                info.cast_const().cast(),
                size_arg,
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::path::PathBuf;

    use super::*;

    struct Files {
        _dir: tempfile::TempDir,
        src: PathBuf,
        dest: PathBuf,
    }

    fn files() -> Files {
        let dir = tempfile::tempdir().unwrap();
        let (src, dest) = (dir.path().join("state.tmp"), dir.path().join("state"));
        std::fs::write(&src, "new").unwrap();
        std::fs::write(&dest, "old").unwrap();
        Files {
            _dir: dir,
            src,
            dest,
        }
    }

    /// Who reads the old file reads it to its end.
    #[test]
    fn a_file_that_is_being_read_is_replaced() {
        let f = files();
        let mut reader = std::fs::File::open(&f.dest).unwrap();
        replace_durably(&f.src, &f.dest).unwrap();
        assert_eq!(std::fs::read_to_string(&f.dest).unwrap(), "new");
        assert!(!f.src.exists());
        let mut old = String::new();
        reader.read_to_string(&mut old).unwrap();
        assert_eq!(old, "old");
    }

    /// Readers that open the file all the time find it there, and whole, and
    /// do not stop the writer.
    #[test]
    fn the_file_is_never_missing_or_half_written() {
        let f = files();
        let whole = |c: char| c.to_string().repeat(10_000);
        std::fs::write(&f.dest, whole('a')).unwrap();
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                scope.spawn(|| {
                    while !done.load(std::sync::atomic::Ordering::Relaxed) {
                        let read = std::fs::read_to_string(&f.dest).unwrap();
                        assert!(read == whole('a') || read == whole('b'));
                    }
                });
            }
            let written = std::panic::catch_unwind(|| {
                for i in 0..200 {
                    std::fs::write(&f.src, whole(if i % 2 == 0 { 'b' } else { 'a' })).unwrap();
                    replace_durably(&f.src, &f.dest).unwrap();
                }
            });
            done.store(true, std::sync::atomic::Ordering::Relaxed);
            written.unwrap();
        });
    }

    /// The error comes at the end, and nothing has changed.
    #[test]
    fn an_error_leaves_both_files() {
        let f = files();
        let missing = f.src.with_extension("missing");
        assert!(replace_durably(&missing, &f.dest).is_err());
        assert_eq!(std::fs::read_to_string(&f.dest).unwrap(), "old");

        let dir = f.dest.with_extension("d");
        std::fs::create_dir(&dir).unwrap();
        assert!(replace_durably(&f.src, &dir).is_err());
        assert!(dir.is_dir() && f.src.exists());
    }

    #[cfg(windows)]
    mod windows {
        use std::os::windows::fs::OpenOptionsExt;
        use std::time::{Duration, Instant};

        use super::*;

        /// As a virus scanner may do it.
        fn open_without_sharing(path: &Path) -> std::fs::File {
            const FILE_SHARE_READ: u32 = 1;
            std::fs::OpenOptions::new()
                .read(true)
                .share_mode(FILE_SHARE_READ)
                .open(path)
                .unwrap()
        }

        #[test]
        fn a_file_held_for_a_moment_is_replaced() {
            let f = files();
            for held in [&f.dest, &f.src] {
                std::fs::write(&f.src, "new").unwrap();
                let file = open_without_sharing(held);
                std::thread::scope(|scope| {
                    scope.spawn(move || {
                        std::thread::sleep(Duration::from_millis(60));
                        drop(file);
                    });
                    replace_durably(&f.src, &f.dest).unwrap();
                });
                assert_eq!(std::fs::read_to_string(&f.dest).unwrap(), "new");
            }
        }

        #[test]
        fn a_file_held_for_long_is_an_error() {
            let f = files();
            let held = open_without_sharing(&f.dest);
            replace_durably(&f.src, &f.dest).unwrap_err();
            drop(held);
            assert_eq!(std::fs::read_to_string(&f.dest).unwrap(), "old");
            assert_eq!(std::fs::read_to_string(&f.src).unwrap(), "new");
        }

        /// Not permitted is not "in use": trying again would not help.
        #[test]
        fn a_read_only_file_is_an_error_at_once() {
            let f = files();
            let set = |readonly| {
                let mut permissions = std::fs::metadata(&f.dest).unwrap().permissions();
                permissions.set_readonly(readonly);
                std::fs::set_permissions(&f.dest, permissions).unwrap();
            };
            set(true);
            let started = Instant::now();
            let error = replace_durably(&f.src, &f.dest).unwrap_err();
            assert!(started.elapsed() < Duration::from_millis(200));
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            set(false);
        }

        /// Longer than the 260 characters of the old limit, and relative
        /// parts.
        #[test]
        fn long_paths_work_with_and_without_a_reader() {
            let f = files();
            let deep = f.dest.with_extension("x".repeat(120)).join("y".repeat(120));
            std::fs::create_dir_all(&deep).unwrap();
            let dest = deep.join("..").join("y".repeat(120)).join("state");
            std::fs::write(&dest, "old").unwrap();
            replace_durably(&f.src, &dest).unwrap();
            std::fs::write(&f.src, "newer").unwrap();
            let _reader = std::fs::File::open(&dest).unwrap();
            replace_durably(&f.src, &dest).unwrap();
            assert_eq!(std::fs::read_to_string(&dest).unwrap(), "newer");
        }
    }
}
