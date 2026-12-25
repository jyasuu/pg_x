//! Shared construction of the local Iceberg catalog.
//!
//! The memory catalog defaults to in-memory storage: without a local-fs
//! storage factory the warehouse path is only a label and data files
//! never reach disk, so a flush can report success (and ack a slot) for
//! data a restart would lose. That bug shipped twice (replicate sink,
//! then export); every catalog in pgx must be built here so the storage
//! factory cannot be forgotten at a third call site. Catalog metadata
//! itself stays in-memory: tables do not survive a restart, but data
//! and metadata files are real files under the warehouse.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use iceberg::memory::{MemoryCatalog, MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
use iceberg::CatalogBuilder;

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
}
