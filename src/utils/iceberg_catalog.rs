//! Shared construction of the local Iceberg catalog.
//!
//! The memory catalog defaults to in-memory storage: without a local-fs
//! storage factory the warehouse path is only a label and data files
//! never reach disk, so a flush can report success (and ack a slot) for
//! data a restart would lose. That bug shipped twice (replicate sink,
//! then export); every catalog in pgx must be built here so the storage
//! factory cannot be forgotten at a third call site. The catalog
//! registry itself is in-memory, so a fresh process sees an empty
//! catalog over a warehouse that already holds tables; callers must
//! run [`register_existing`] before deciding a table does not exist,
//! or create_table over the same location orphans every previously
//! flushed (and possibly slot-acked) row. The same staleness bites
//! two live writers over one warehouse: each catalog only sees its
//! own commits, so a flush based on the catalog snapshot silently
//! drops the other writer's rows. Callers therefore hold
//! [`lock_table`] across register/load/commit and re-register from
//! disk on every flush, which serializes writers and bases each
//! commit on the latest on-disk metadata.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use iceberg::memory::{MemoryCatalog, MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
use iceberg::table::Table;
use iceberg::{Catalog, CatalogBuilder, TableCreation, TableIdent};

/// Build a memory catalog whose files land under `warehouse_path`.
pub async fn local_catalog(warehouse_path: &str) -> Result<MemoryCatalog> {
    MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
        .load(
            "pgx",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_string(),
                format!("file://{warehouse_path}"),
            )]),
        )
        .await
        .context("Failed to create Iceberg catalog")
}

/// Re-register a table from the latest metadata on disk.
///
/// The memory catalog starts empty every process, while table metadata
/// files persist at `<warehouse>/<namespace>/<table>/metadata/`.
/// Without this, `table_exists` is always false after a restart and
/// `create_table` over the same location starts a fresh table whose
/// snapshots exclude all previously flushed data. It also refreshes a
/// table this catalog already knows: another writer may have
/// committed since, and appending on the stale in-memory snapshot
/// silently drops that writer's rows (commits write metadata to disk
/// before returning, so disk is never behind the catalog). Returns
/// true when an existing table is registered afterwards.
pub async fn register_existing(
    catalog: &MemoryCatalog,
    warehouse_path: &str,
    table_ident: &TableIdent,
) -> Result<bool> {
    let namespace = table_ident.namespace().to_url_string();
    let metadata_dir = std::path::Path::new(warehouse_path)
        .join(&namespace)
        .join(table_ident.name())
        .join("metadata");
    let entries = match std::fs::read_dir(&metadata_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => {
            return Err(e).with_context(|| {
                format!(
                    "Failed to scan iceberg metadata dir {}",
                    metadata_dir.display()
                )
            })
        }
    };
    // Metadata files are `<version>-<uuid>.metadata.json`; the highest
    // version is the current table state.
    let latest = entries
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            let version: u64 = name.split('-').next()?.parse().ok()?;
            name.ends_with(".metadata.json")
                .then(|| (version, entry.path()))
        })
        .max_by_key(|(version, _)| *version);
    let Some((_, path)) = latest else {
        return catalog.table_exists(table_ident).await.map_err(Into::into);
    };
    if !catalog.namespace_exists(table_ident.namespace()).await? {
        catalog
            .create_namespace(table_ident.namespace(), HashMap::new())
            .await?;
    }
    let location = format!("file://{}", path.display());
    if catalog.table_exists(table_ident).await? {
        // Already registered: refresh only when disk moved past the
        // catalog snapshot. register_table refuses duplicates, so
        // drop the registry entry first (memory catalog: files stay).
        let current = catalog.load_table(table_ident).await?;
        if current.metadata_location() == Some(location.as_str()) {
            return Ok(true);
        }
        catalog.drop_table(table_ident).await?;
    }
    catalog
        .register_table(table_ident, location)
        .await
        .with_context(|| {
            format!(
                "Failed to re-register existing iceberg table {} from {}",
                table_ident.name(),
                path.display()
            )
        })?;
    Ok(true)
}

/// Replace a table: drop the registry entry AND delete its files.
///
/// `drop_table` on the memory catalog only forgets the registry
/// entry; the old table's metadata files stay on disk with version
/// numbers past what a fresh `create_table` writes, so the next
/// process's [`register_existing`] picks the old table back up and
/// the replacement is orphaned. Callers must hold [`lock_table`].
pub async fn replace_table(
    catalog: &MemoryCatalog,
    warehouse_path: &str,
    table_ident: &TableIdent,
    creation: TableCreation,
) -> Result<Table> {
    if catalog.table_exists(table_ident).await? {
        catalog.drop_table(table_ident).await?;
    }
    // The table directory is deleted recursively; refuse anything
    // that is not a single plain path component so a crafted
    // namespace/table name cannot aim the delete outside the
    // warehouse table directory.
    let namespace = table_ident.namespace().to_url_string();
    for component in [&namespace, table_ident.name()] {
        if component.is_empty()
            || component == "."
            || component == ".."
            || component.contains(['/', '\\'])
        {
            anyhow::bail!(
                "Refusing to replace iceberg table with unsafe path component {component:?}"
            );
        }
    }
    let table_dir = std::path::Path::new(warehouse_path)
        .join(&namespace)
        .join(table_ident.name());
    match std::fs::remove_dir_all(&table_dir) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(e).with_context(|| {
                format!(
                    "Failed to delete replaced iceberg table dir {}",
                    table_dir.display()
                )
            })
        }
    }
    catalog
        .create_table(table_ident.namespace(), creation)
        .await
        .context("Failed to create replacement Iceberg table")
}

/// Make a just-committed table durable before the caller acks.
///
/// The iceberg crate's local-fs storage syncs data/manifest file
/// contents on writer close, but writes the table metadata JSON
/// with plain `fs::write` (no fsync) and never fsyncs any
/// directory. After a power loss the newest metadata file can be
/// torn or missing entirely — and with it every row the flush
/// covered, even though the slot was acked on flush success.
/// Sync every metadata file's contents, then the data/metadata/
/// table/namespace/warehouse directories so the new file names
/// themselves survive. Data file contents are already synced by
/// the writer; only their names need the data dir sync. Callers
/// hold [`lock_table`]; a sync failure after commit must surface
/// as an error so the batch is redelivered (duplicate append,
/// deduped by event id) rather than acked without durability.
pub fn sync_table(warehouse_path: &str, table_ident: &TableIdent) -> Result<()> {
    let namespace_dir =
        std::path::Path::new(warehouse_path).join(table_ident.namespace().to_url_string());
    let table_dir = namespace_dir.join(table_ident.name());
    let metadata_dir = table_dir.join("metadata");
    let entries = std::fs::read_dir(&metadata_dir).with_context(|| {
        format!(
            "Failed to scan iceberg metadata dir {} for fsync",
            metadata_dir.display()
        )
    })?;
    for entry in entries {
        let entry = entry.with_context(|| format!("Failed to list {}", metadata_dir.display()))?;
        let path = entry.path();
        // symlink_metadata via file_type: a dangling symlink must
        // fail the sync, not be skipped as "not a file".
        if !entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
            std::fs::File::open(&path)
                .and_then(|f| f.sync_all())
                .with_context(|| format!("Failed to fsync iceberg file {}", path.display()))?;
        }
    }
    #[cfg(unix)]
    for dir in [
        table_dir.join("data"),
        metadata_dir,
        table_dir,
        namespace_dir,
        std::path::PathBuf::from(warehouse_path),
    ] {
        if dir.is_dir() {
            std::fs::File::open(&dir)
                .and_then(|f| f.sync_all())
                .with_context(|| format!("Failed to fsync iceberg dir {}", dir.display()))?;
        }
    }
    Ok(())
}

/// Cross-process lock for one warehouse table, held across
/// register/load/commit so two writers cannot interleave a refresh
/// with the other's commit. Same O_EXCL lock-file pattern as the DLQ
/// store; a lock older than ten minutes is treated as crashed-holder
/// debris (a bounded flush chunk finishes far sooner).
pub struct TableLockGuard {
    lock_path: std::path::PathBuf,
}

impl Drop for TableLockGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.lock_path);
    }
}

pub async fn lock_table(warehouse_path: &str, table_ident: &TableIdent) -> Result<TableLockGuard> {
    let dir = std::path::Path::new(warehouse_path).join(table_ident.namespace().to_url_string());
    std::fs::create_dir_all(&dir)
        .with_context(|| format!("Failed to create iceberg namespace dir {}", dir.display()))?;
    let lock_path = dir.join(format!("{}.pgx-lock", table_ident.name()));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        match opts.open(&lock_path) {
            Ok(mut f) => {
                use std::io::Write;
                let _ = writeln!(f, "{}", std::process::id());
                return Ok(TableLockGuard { lock_path });
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if let Ok(meta) = std::fs::metadata(&lock_path) {
                    if let Ok(modified) = meta.modified() {
                        if modified.elapsed().unwrap_or_default()
                            > std::time::Duration::from_secs(600)
                        {
                            let _ = std::fs::remove_file(&lock_path);
                            continue;
                        }
                    }
                }
                if std::time::Instant::now() >= deadline {
                    anyhow::bail!(
                        "Timed out waiting for iceberg table lock {} (another pgx                          process may be writing this table; if none is, remove                          the lock file)",
                        lock_path.display()
                    );
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Err(e) => {
                return Err(e).with_context(|| {
                    format!("Cannot create iceberg table lock {}", lock_path.display())
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};

    /// Regression: a table created through this catalog must write its
    /// metadata under the warehouse on disk. With the catalog's default
    /// in-memory storage this succeeds while writing zero files.
    #[tokio::test]
    async fn local_catalog_writes_table_metadata_to_disk() {
        let dir =
            std::env::temp_dir().join(format!("pgx-iceberg-catalog-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let warehouse = dir.to_string_lossy().into_owned();

        let catalog = local_catalog(&warehouse).await.unwrap();
        let ns = NamespaceIdent::new("default".to_string());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap();
        catalog
            .create_table(
                &ns,
                TableCreation::builder()
                    .name("t".to_string())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap();
        assert!(catalog
            .table_exists(&TableIdent::from_strs(["default", "t"]).unwrap())
            .await
            .unwrap());

        fn count_files(dir: &std::path::Path) -> usize {
            std::fs::read_dir(dir)
                .map(|entries| {
                    entries
                        .flatten()
                        .map(|e| {
                            if e.path().is_dir() {
                                count_files(&e.path())
                            } else {
                                1
                            }
                        })
                        .sum()
                })
                .unwrap_or(0)
        }
        let files = count_files(&dir);
        let _ = std::fs::remove_dir_all(&dir);
        assert!(files > 0, "warehouse must contain real files, found none");
    }

    fn schema_with(field: &str) -> Schema {
        Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                field,
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap()
    }

    /// Regression: export Replace dropped only the in-memory registry
    /// entry and created a fresh table over the same location. The old
    /// table's higher-version metadata files stayed on disk, so the
    /// next process's register_existing picked the OLD table back up
    /// and the replaced rows were orphaned.
    #[tokio::test]
    async fn replace_table_does_not_resurrect_old_metadata() {
        let dir =
            std::env::temp_dir().join(format!("pgx-iceberg-replace-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let warehouse = dir.to_string_lossy().into_owned();
        let ns = NamespaceIdent::new("default".to_string());
        let ident = TableIdent::from_strs(["default", "t"]).unwrap();

        // Old table with a committed history: metadata version well
        // past what a fresh create_table writes.
        let catalog = local_catalog(&warehouse).await.unwrap();
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        catalog
            .create_table(
                &ns,
                TableCreation::builder()
                    .name("t".to_string())
                    .schema(schema_with("old_col"))
                    .build(),
            )
            .await
            .unwrap();
        let metadata_dir = dir.join("default").join("t").join("metadata");
        let original = std::fs::read_dir(&metadata_dir)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .find(|p| p.to_string_lossy().ends_with(".metadata.json"))
            .unwrap();
        std::fs::copy(&original, metadata_dir.join("00007-deadbeef.metadata.json")).unwrap();

        // Replace in a fresh process, as export does.
        let catalog = local_catalog(&warehouse).await.unwrap();
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        assert!(register_existing(&catalog, &warehouse, &ident)
            .await
            .unwrap());
        replace_table(
            &catalog,
            &warehouse,
            &ident,
            TableCreation::builder()
                .name("t".to_string())
                .schema(schema_with("new_col"))
                .build(),
        )
        .await
        .unwrap();

        // A later process must see the replacement, not the old table.
        let catalog = local_catalog(&warehouse).await.unwrap();
        assert!(register_existing(&catalog, &warehouse, &ident)
            .await
            .unwrap());
        let table = catalog.load_table(&ident).await.unwrap();
        let fields: Vec<&str> = table
            .metadata()
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(fields, vec!["new_col"]);
    }

    /// The crate writes metadata JSON without fsync and never syncs
    /// directories, so sync_table is the only thing making a
    /// committed flush survive power loss. It must succeed on a
    /// real table layout and fail loudly (not ack) when the
    /// metadata it should sync is missing or unreadable.
    #[test]
    fn sync_table_covers_metadata_and_fails_loud() {
        let dir =
            std::env::temp_dir().join(format!("pgx-iceberg-sync-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let warehouse = dir.to_string_lossy().into_owned();
        let ident = TableIdent::from_strs(["default", "t"]).unwrap();

        // No table on disk: error, never a silent Ok.
        assert!(sync_table(&warehouse, &ident).is_err());

        let metadata_dir = dir.join("default").join("t").join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        std::fs::create_dir_all(dir.join("default").join("t").join("data")).unwrap();
        std::fs::write(metadata_dir.join("00001-x.metadata.json"), b"{}").unwrap();
        sync_table(&warehouse, &ident).unwrap();

        #[cfg(unix)]
        {
            // A metadata entry that cannot be opened must fail the
            // sync so the flush is redelivered instead of acked.
            std::os::unix::fs::symlink(
                dir.join("does-not-exist"),
                metadata_dir.join("00002-x.metadata.json"),
            )
            .unwrap();
            assert!(sync_table(&warehouse, &ident).is_err());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
