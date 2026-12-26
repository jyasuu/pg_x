//! Capped reads for operator-supplied files (config, SQL files, GraphQL
//! schema/query files, TLS material, backfill state).
//!
//! These files are operator assets, but `std::fs::read_to_string` on a
//! mistyped path — a huge log, a device like `/dev/zero`, a FIFO fed by
//! something else — buffers without bound until OOM instead of failing
//! loud. Every operator file in the binary is read through here so the
//! cap cannot drift between paths. 16 MiB is far beyond any real config,
//! SQL file, SDL, or PEM bundle.

use std::io::Read;
use std::path::Path;

pub const OPERATOR_FILE_CAP: u64 = 16 * 1024 * 1024;

/// Total budget for one operator directory scan (GraphQL schema/query
/// dirs): the per-file cap alone does not bound the sum — a directory
/// of many just-under-cap files is retained whole (schema SDLs) or
/// parsed into a registry (queries). 64 MiB / 4096 files is far beyond
/// any real schema or query set.
pub const OPERATOR_DIR_BYTE_CAP: u64 = 64 * 1024 * 1024;
pub const OPERATOR_DIR_FILE_CAP: usize = 4096;

/// Running total for a directory scan; charge each file read against
/// it and fail loud past either cap instead of buffering the whole
/// directory.
#[derive(Debug)]
pub struct DirBudget {
    byte_cap: u64,
    file_cap: usize,
    bytes: u64,
    files: usize,
}

impl DirBudget {
    pub fn new() -> Self {
        Self::with_caps(OPERATOR_DIR_BYTE_CAP, OPERATOR_DIR_FILE_CAP)
    }

    pub fn with_caps(byte_cap: u64, file_cap: usize) -> Self {
        Self {
            byte_cap,
            file_cap,
            bytes: 0,
            files: 0,
        }
    }

    pub fn charge(&mut self, path: &Path, len: usize) -> std::io::Result<()> {
        self.files += 1;
        self.bytes = self.bytes.saturating_add(len as u64);
        if self.files > self.file_cap || self.bytes > self.byte_cap {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "operator directory scan exceeds its budget ({} files / {} bytes so far, caps {} files / {} bytes) at {}; refusing to load more",
                    self.files,
                    self.bytes,
                    self.file_cap,
                    self.byte_cap,
                    path.display()
                ),
            ));
        }
        Ok(())
    }
}

impl Default for DirBudget {
    fn default() -> Self {
        Self::new()
    }
}

/// Read a whole file, failing if it exceeds `cap` bytes. The error for
/// an oversized file names the path and the cap; other I/O errors pass
/// through unchanged (kind preserved, e.g. `NotFound`).
pub fn read_capped(path: &Path, cap: u64) -> std::io::Result<Vec<u8>> {
    let file = std::fs::File::open(path)?;
    let mut buf = Vec::new();
    // cap + 1 distinguishes "exactly cap" from "over cap" without ever
    // buffering more than one byte past the limit.
    file.take(cap + 1).read_to_end(&mut buf)?;
    if buf.len() as u64 > cap {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "{} exceeds the {cap}-byte operator file cap; refusing to load it",
                path.display()
            ),
        ));
    }
    Ok(buf)
}

/// [`read_capped`] plus UTF-8 validation, mirroring `read_to_string`.
pub fn read_text_capped(path: &Path, cap: u64) -> std::io::Result<String> {
    let bytes = read_capped(path, cap)?;
    String::from_utf8(bytes).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{} is not valid UTF-8: {e}", path.display()),
        )
    })
}

/// Publish a file atomically: `write` fills a temp sibling, then the
/// temp file is fsynced and renamed over `path` (and the directory
/// fsynced on unix so the rename itself is durable).
///
/// Export writers used to `File::create` the target directly, which
/// truncates the previous good export up front: a failure or crash
/// mid-write destroyed it and left a partial file that readers treat
/// as a complete export. With this helper a failed write leaves the
/// previous file untouched and no temp behind. Note the rename
/// replaces a symlink at `path` itself rather than following it, and
/// the published file keeps the previous file's permissions when one
/// exists.
/// Fsync the directory containing `path` so a rename/removal of
/// `path` itself survives power loss (fsyncing the file alone does
/// not make the directory entry durable). No-op off unix, where
/// directories cannot be opened this way.
pub fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        std::fs::File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

pub fn write_atomically<F, E>(path: &Path, write: F) -> Result<(), E>
where
    F: FnOnce(&Path) -> Result<(), E>,
    E: From<std::io::Error>,
{
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => Path::new(".").to_path_buf(),
    };
    let file_name = path.file_name().ok_or_else(|| {
        E::from(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{} has no file name", path.display()),
        ))
    })?;
    let tmp_path = parent.join(format!(
        ".{}.pgx-tmp-{}",
        file_name.to_string_lossy(),
        uuid::Uuid::new_v4()
    ));

    let result = (|| -> Result<(), E> {
        write(&tmp_path)?;
        // Preserve the replaced file's permissions across the rename.
        if let Ok(meta) = std::fs::metadata(path) {
            std::fs::set_permissions(&tmp_path, meta.permissions())?;
        }
        std::fs::File::open(&tmp_path)?.sync_all()?;
        std::fs::rename(&tmp_path, path)?;
        sync_parent_dir(path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_file(name: &str, contents: &[u8]) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("pgx-fs-test-{}-{name}", std::process::id()));
        std::fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn sync_parent_dir_accepts_bare_and_nested_paths() {
        // Bare file name: parent is the current directory.
        sync_parent_dir(Path::new("config.toml")).unwrap();
        let dir = std::env::temp_dir().join(format!("pgx-fs-sync-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        sync_parent_dir(&dir.join("state.json")).unwrap();
        // A missing parent is an error, not a silent no-op: callers
        // that just renamed into it must hear durability failed.
        assert!(sync_parent_dir(&dir.join("gone").join("state.json")).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn capped_read_accepts_exactly_cap_and_rejects_over() {
        let path = temp_file("cap", b"12345678");
        assert_eq!(read_capped(&path, 8).unwrap(), b"12345678");
        let err = read_capped(&path, 7).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("operator file cap"), "{err}");
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn dir_budget_bounds_total_bytes_and_file_count() {
        let path = Path::new("schema/a.graphql");
        let mut budget = DirBudget::with_caps(10, 2);
        budget.charge(path, 6).unwrap();
        budget.charge(path, 4).unwrap();
        // Third file: count cap fires even though bytes would fit.
        let err = budget.charge(path, 0).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("budget"), "{err}");

        let mut budget = DirBudget::with_caps(10, 100);
        budget.charge(path, 10).unwrap();
        // One byte past the total: byte cap fires.
        assert!(budget.charge(path, 1).is_err());
    }

    #[test]
    fn capped_read_preserves_not_found_and_rejects_bad_utf8() {
        let missing = std::env::temp_dir().join("pgx-fs-test-definitely-missing");
        assert_eq!(
            read_capped(&missing, 8).unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        let path = temp_file("utf8", &[0xff, 0xfe]);
        assert_eq!(
            read_text_capped(&path, 8).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn atomic_write_replaces_and_failed_write_keeps_previous() {
        let dir = std::env::temp_dir().join(format!("pgx-fs-atomic-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("export.json");
        std::fs::write(&path, b"previous").unwrap();

        // A failing writer must not truncate the previous export or
        // leave its temp file behind.
        let err = write_atomically::<_, std::io::Error>(&path, |tmp| {
            std::fs::write(tmp, b"partial")?;
            Err(std::io::Error::other("boom"))
        })
        .unwrap_err();
        assert_eq!(err.to_string(), "boom");
        assert_eq!(std::fs::read(&path).unwrap(), b"previous");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);

        write_atomically::<_, std::io::Error>(&path, |tmp| std::fs::write(tmp, b"new")).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
