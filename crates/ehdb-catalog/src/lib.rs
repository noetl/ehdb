use std::collections::{BTreeMap, BTreeSet};

use ehdb_core::{
    EhdbError, NamespaceName, PrincipalId, Result, SnapshotId, TableId, TableName, TableSchema,
    TenantId, TransactionId,
};
use ehdb_storage::ObjectRef;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TableKey {
    tenant: TenantId,
    namespace: NamespaceName,
    name: TableName,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TableIdentity {
    tenant: TenantId,
    namespace: NamespaceName,
    id: TableId,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SnapshotKey {
    table: TableIdentity,
    snapshot: SnapshotId,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ScanGrantKey {
    table: TableIdentity,
    principal: PrincipalId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogTable {
    pub id: TableId,
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub name: TableName,
    pub schema: TableSchema,
    pub created_by: TransactionId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogSnapshot {
    pub id: SnapshotId,
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub table_id: TableId,
    pub parent: Option<SnapshotId>,
    pub files: Vec<ObjectRef>,
    pub committed_by: TransactionId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogScanGrant {
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub table_id: TableId,
    pub principal: PrincipalId,
    pub granted_by: TransactionId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateTable {
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub name: TableName,
    pub schema: TableSchema,
    pub transaction_id: TransactionId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropTable {
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub table_id: TableId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitSnapshot {
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub table_id: TableId,
    pub snapshot_id: SnapshotId,
    pub parent_snapshot: Option<SnapshotId>,
    pub files: Vec<ObjectRef>,
    pub transaction_id: TransactionId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantScan {
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub table_id: TableId,
    pub principal: PrincipalId,
    pub transaction_id: TransactionId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevokeScan {
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub table_id: TableId,
    pub principal: PrincipalId,
}

#[derive(Debug, Clone, Default)]
pub struct InMemoryCatalog {
    tables: BTreeMap<TableKey, CatalogTable>,
    tables_by_id: BTreeMap<TableIdentity, CatalogTable>,
    snapshots: BTreeMap<SnapshotKey, CatalogSnapshot>,
    latest_snapshots: BTreeMap<TableIdentity, SnapshotId>,
    scan_grants: BTreeMap<ScanGrantKey, CatalogScanGrant>,
    /// Snapshot ids of dropped table incarnations (noetl/ehdb#456).
    ///
    /// ⚠ `TableId::for_table` gives a recreated table the same id, and a
    /// snapshot's objects live under `tables/<table_id>/snapshots/<snapshot_id>/`,
    /// immutable and never deleted by `drop_table`. A snapshot id is therefore
    /// unique across every incarnation of a table id, not just the live one:
    /// reusing a retired id would target the dropped table's objects.
    retired_snapshots: BTreeSet<SnapshotKey>,
}

impl InMemoryCatalog {
    pub fn create_table(&mut self, request: CreateTable) -> Result<CatalogTable> {
        let key = TableKey {
            tenant: request.tenant.clone(),
            namespace: request.namespace.clone(),
            name: request.name.clone(),
        };

        if self.tables.contains_key(&key) {
            return Err(EhdbError::AlreadyExists(format!(
                "{}.{}.{}",
                key.tenant, key.namespace, key.name
            )));
        }

        let table = CatalogTable {
            id: TableId::for_table(&request.tenant, &request.namespace, &request.name)?,
            tenant: request.tenant,
            namespace: request.namespace,
            name: request.name,
            schema: request.schema,
            created_by: request.transaction_id,
        };

        let identity = TableIdentity {
            tenant: table.tenant.clone(),
            namespace: table.namespace.clone(),
            id: table.id.clone(),
        };

        self.tables.insert(key, table.clone());
        self.tables_by_id.insert(identity, table.clone());
        Ok(table)
    }

    pub fn commit_snapshot(&mut self, request: CommitSnapshot) -> Result<CatalogSnapshot> {
        self.commit_snapshot_inner(request, true)
    }

    /// Restore a snapshot from an existing journal without applying
    /// validations introduced after that journal was written.
    ///
    /// New commits must use [`Self::commit_snapshot`].
    #[doc(hidden)]
    pub fn commit_replayed_snapshot(&mut self, request: CommitSnapshot) -> Result<CatalogSnapshot> {
        self.commit_snapshot_inner(request, false)
    }

    fn commit_snapshot_inner(
        &mut self,
        request: CommitSnapshot,
        live: bool,
    ) -> Result<CatalogSnapshot> {
        if request.files.is_empty() {
            return Err(EhdbError::InvalidState(
                "snapshot requires at least one object reference".to_string(),
            ));
        }

        let table = TableIdentity {
            tenant: request.tenant.clone(),
            namespace: request.namespace.clone(),
            id: request.table_id.clone(),
        };
        if !self.tables_by_id.contains_key(&table) {
            return Err(EhdbError::NotFound(format!(
                "{}.{}.{}",
                table.tenant, table.namespace, table.id
            )));
        }
        if live {
            // ⚠ Compare strictly validated segments, never string prefixes: a
            // deserialized path only meets the legacy rule, and a string
            // prefix would accept `.../tables/<id>/./x` or `.../tables/<id>//x`
            // (noetl/ehdb#456).
            let table_prefix = [
                request.tenant.as_str(),
                request.namespace.as_str(),
                "tables",
                request.table_id.as_str(),
            ];
            for file in &request.files {
                let segments = file.path.strict_segments()?;
                if segments.len() <= table_prefix.len()
                    || segments[..table_prefix.len()] != table_prefix
                {
                    return Err(EhdbError::InvalidState(format!(
                        "snapshot file {} is outside table path {}/",
                        file.path.as_str(),
                        table_prefix.join("/")
                    )));
                }
            }
        }

        let expected_parent = self.latest_snapshots.get(&table).cloned();
        if request.parent_snapshot != expected_parent {
            return Err(EhdbError::InvalidState(format!(
                "snapshot parent mismatch for {}.{}.{}: expected {:?}, got {:?}",
                table.tenant, table.namespace, table.id, expected_parent, request.parent_snapshot
            )));
        }

        let key = SnapshotKey {
            table: table.clone(),
            snapshot: request.snapshot_id.clone(),
        };
        if self.snapshots.contains_key(&key) {
            return Err(EhdbError::AlreadyExists(format!(
                "{}.{}.{}@{}",
                table.tenant, table.namespace, table.id, key.snapshot
            )));
        }
        // Replay stays lenient: a journal is history, and refusing it here
        // would make an existing store unopenable.
        if live && self.retired_snapshots.contains(&key) {
            return Err(EhdbError::AlreadyExists(format!(
                "{}.{}.{}@{} was used by a dropped incarnation of this table; \
                 snapshot ids are never reused",
                table.tenant, table.namespace, table.id, key.snapshot
            )));
        }

        let snapshot = CatalogSnapshot {
            id: request.snapshot_id,
            tenant: request.tenant,
            namespace: request.namespace,
            table_id: request.table_id,
            parent: request.parent_snapshot,
            files: request.files,
            committed_by: request.transaction_id,
        };

        self.snapshots.insert(key, snapshot.clone());
        self.latest_snapshots.insert(table, snapshot.id.clone());
        Ok(snapshot)
    }

    pub fn get_table(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        name: &TableName,
    ) -> Result<&CatalogTable> {
        let key = TableKey {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: name.clone(),
        };

        self.tables
            .get(&key)
            .ok_or_else(|| EhdbError::NotFound(format!("{tenant}.{namespace}.{name}")))
    }

    pub fn table_count(&self) -> usize {
        self.tables.len()
    }

    pub fn drop_table(&mut self, request: DropTable) -> Result<CatalogTable> {
        let identity = TableIdentity {
            tenant: request.tenant,
            namespace: request.namespace,
            id: request.table_id,
        };
        let table = self.tables_by_id.remove(&identity).ok_or_else(|| {
            EhdbError::NotFound(format!(
                "{}.{}.{}",
                identity.tenant, identity.namespace, identity.id
            ))
        })?;
        let key = TableKey {
            tenant: table.tenant.clone(),
            namespace: table.namespace.clone(),
            name: table.name.clone(),
        };

        self.tables.remove(&key);
        let retired: Vec<SnapshotKey> = self
            .snapshots
            .keys()
            .filter(|key| key.table == identity)
            .cloned()
            .collect();
        for key in retired {
            self.snapshots.remove(&key);
            self.retired_snapshots.insert(key);
        }
        self.latest_snapshots.remove(&identity);
        self.scan_grants.retain(|key, _| key.table != identity);
        Ok(table)
    }

    pub fn get_snapshot(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        table_id: &TableId,
        snapshot_id: &SnapshotId,
    ) -> Result<&CatalogSnapshot> {
        let key = SnapshotKey {
            table: TableIdentity {
                tenant: tenant.clone(),
                namespace: namespace.clone(),
                id: table_id.clone(),
            },
            snapshot: snapshot_id.clone(),
        };

        self.snapshots.get(&key).ok_or_else(|| {
            EhdbError::NotFound(format!("{tenant}.{namespace}.{table_id}@{snapshot_id}"))
        })
    }

    pub fn latest_snapshot(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        table_id: &TableId,
    ) -> Result<&CatalogSnapshot> {
        let table = TableIdentity {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            id: table_id.clone(),
        };
        let snapshot_id = self
            .latest_snapshots
            .get(&table)
            .ok_or_else(|| EhdbError::NotFound(format!("{tenant}.{namespace}.{table_id}")))?;
        self.get_snapshot(tenant, namespace, table_id, snapshot_id)
    }

    pub fn snapshot_count(&self) -> usize {
        self.snapshots.len()
    }

    /// Whether `snapshot_id` was ever committed for `table_id`, by the live
    /// table or by any dropped incarnation of the same table id.
    ///
    /// A used id must not be committed again: its object path may already
    /// hold immutable objects.
    pub fn is_snapshot_id_used(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        table_id: &TableId,
        snapshot_id: &SnapshotId,
    ) -> bool {
        let key = SnapshotKey {
            table: TableIdentity {
                tenant: tenant.clone(),
                namespace: namespace.clone(),
                id: table_id.clone(),
            },
            snapshot: snapshot_id.clone(),
        };
        self.snapshots.contains_key(&key) || self.retired_snapshots.contains(&key)
    }

    /// The first `snapshot-NNNN` id, probing upward from `snapshot-0001`,
    /// never used by any incarnation of `table_id` (live or dropped).
    ///
    /// Deterministic (a function of catalog state, which is a function of the
    /// journal), so it is stable in tests and identical on every replica.
    pub fn mint_snapshot_id(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        table_id: &TableId,
    ) -> Result<SnapshotId> {
        // Only finitely many ids are used, so the probe ends within
        // `used + 1` iterations.
        let mut n: u64 = 1;
        loop {
            let candidate = SnapshotId::new(format!("snapshot-{n:04}"))?;
            if !self.is_snapshot_id_used(tenant, namespace, table_id, &candidate) {
                return Ok(candidate);
            }
            n += 1;
        }
    }

    pub fn grant_scan(&mut self, request: GrantScan) -> Result<CatalogScanGrant> {
        let table = TableIdentity {
            tenant: request.tenant.clone(),
            namespace: request.namespace.clone(),
            id: request.table_id.clone(),
        };
        if !self.tables_by_id.contains_key(&table) {
            return Err(EhdbError::NotFound(format!(
                "{}.{}.{}",
                table.tenant, table.namespace, table.id
            )));
        }

        let key = ScanGrantKey {
            table,
            principal: request.principal.clone(),
        };
        if self.scan_grants.contains_key(&key) {
            return Err(EhdbError::AlreadyExists(format!(
                "{}.{}.{}#{}",
                key.table.tenant, key.table.namespace, key.table.id, key.principal
            )));
        }

        let grant = CatalogScanGrant {
            tenant: request.tenant,
            namespace: request.namespace,
            table_id: request.table_id,
            principal: request.principal,
            granted_by: request.transaction_id,
        };
        self.scan_grants.insert(key, grant.clone());
        Ok(grant)
    }

    pub fn can_scan(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        table_id: &TableId,
        principal: &PrincipalId,
    ) -> bool {
        self.scan_grants.contains_key(&ScanGrantKey {
            table: TableIdentity {
                tenant: tenant.clone(),
                namespace: namespace.clone(),
                id: table_id.clone(),
            },
            principal: principal.clone(),
        })
    }

    pub fn revoke_scan(&mut self, request: RevokeScan) -> Result<CatalogScanGrant> {
        let table = TableIdentity {
            tenant: request.tenant,
            namespace: request.namespace,
            id: request.table_id,
        };
        if !self.tables_by_id.contains_key(&table) {
            return Err(EhdbError::NotFound(format!(
                "{}.{}.{}",
                table.tenant, table.namespace, table.id
            )));
        }

        let key = ScanGrantKey {
            table,
            principal: request.principal,
        };
        self.scan_grants.remove(&key).ok_or_else(|| {
            EhdbError::NotFound(format!(
                "{}.{}.{}#{}",
                key.table.tenant, key.table.namespace, key.table.id, key.principal
            ))
        })
    }

    pub fn scan_grant_count(&self) -> usize {
        self.scan_grants.len()
    }
}

#[cfg(test)]
mod tests {
    use ehdb_core::{ColumnSchema, DataType};
    use ehdb_storage::{ObjectDigest, ObjectPath, ObjectPlacement};

    use super::*;

    fn create_table_request() -> CreateTable {
        CreateTable {
            tenant: TenantId::new("tenant-a").unwrap(),
            namespace: NamespaceName::new("system").unwrap(),
            name: TableName::new("executions").unwrap(),
            schema: TableSchema::new(vec![ColumnSchema::new(
                "execution_id",
                DataType::Utf8,
                false,
            )
            .unwrap()])
            .unwrap(),
            transaction_id: TransactionId::new("txn-0001").unwrap(),
        }
    }

    fn object_ref(path: &str) -> ObjectRef {
        ObjectRef {
            path: ObjectPath::new(path).unwrap(),
            len: 128,
            digest: ObjectDigest::new(format!("sha256:{}", "a".repeat(64))).unwrap(),
            placement: ObjectPlacement::local_dev(),
        }
    }

    fn commit_snapshot_request(table_id: TableId, snapshot_id: &str) -> CommitSnapshot {
        let file = object_ref(&format!(
            "tenant-a/system/tables/{table_id}/snapshots/{snapshot_id}/part-000.arrow"
        ));
        CommitSnapshot {
            tenant: TenantId::new("tenant-a").unwrap(),
            namespace: NamespaceName::new("system").unwrap(),
            table_id,
            snapshot_id: SnapshotId::new(snapshot_id).unwrap(),
            parent_snapshot: None,
            files: vec![file],
            transaction_id: TransactionId::new(format!("txn-{snapshot_id}")).unwrap(),
        }
    }

    fn grant_scan_request(table_id: TableId, principal: &str) -> GrantScan {
        GrantScan {
            tenant: TenantId::new("tenant-a").unwrap(),
            namespace: NamespaceName::new("system").unwrap(),
            table_id,
            principal: PrincipalId::new(principal).unwrap(),
            transaction_id: TransactionId::new(format!("txn-grant-{principal}")).unwrap(),
        }
    }

    fn drop_table_request(table_id: TableId) -> DropTable {
        DropTable {
            tenant: TenantId::new("tenant-a").unwrap(),
            namespace: NamespaceName::new("system").unwrap(),
            table_id,
        }
    }

    fn revoke_scan_request(table_id: TableId, principal: &str) -> RevokeScan {
        RevokeScan {
            tenant: TenantId::new("tenant-a").unwrap(),
            namespace: NamespaceName::new("system").unwrap(),
            table_id,
            principal: PrincipalId::new(principal).unwrap(),
        }
    }

    fn add_unknown(mut value: serde_json::Value, pointer: &str) -> serde_json::Value {
        let target = if pointer.is_empty() {
            &mut value
        } else {
            value.pointer_mut(pointer).unwrap()
        };
        target
            .as_object_mut()
            .unwrap()
            .insert("unexpected".to_string(), serde_json::json!("field"));
        value
    }

    fn assert_unknown_rejected<T>(value: serde_json::Value, pointer: &str)
    where
        T: for<'de> Deserialize<'de>,
    {
        let value = add_unknown(value, pointer);
        assert!(serde_json::from_value::<T>(value).is_err());
    }

    #[test]
    fn creates_and_reads_table() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();

        let found = catalog
            .get_table(&table.tenant, &table.namespace, &table.name)
            .unwrap();

        assert_eq!(found.id, table.id);
        assert_eq!(catalog.table_count(), 1);
    }

    #[test]
    fn catalog_metadata_json_rejects_unknown_fields() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();
        let snapshot = catalog
            .commit_snapshot(commit_snapshot_request(table.id.clone(), "snapshot-0001"))
            .unwrap();
        let grant = catalog
            .grant_scan(grant_scan_request(table.id.clone(), "worker-system"))
            .unwrap();
        let create = create_table_request();
        let commit = commit_snapshot_request(table.id.clone(), "snapshot-0002");
        let grant_request = grant_scan_request(table.id.clone(), "worker-other");
        let drop_request = drop_table_request(table.id.clone());
        let revoke_request = revoke_scan_request(table.id.clone(), "worker-system");

        assert_unknown_rejected::<CatalogTable>(serde_json::to_value(&table).unwrap(), "");
        assert_unknown_rejected::<CatalogTable>(serde_json::to_value(&table).unwrap(), "/schema");
        assert_unknown_rejected::<CatalogTable>(
            serde_json::to_value(&table).unwrap(),
            "/schema/columns/0",
        );
        assert_unknown_rejected::<CatalogSnapshot>(serde_json::to_value(&snapshot).unwrap(), "");
        assert_unknown_rejected::<CatalogSnapshot>(
            serde_json::to_value(&snapshot).unwrap(),
            "/files/0",
        );
        assert_unknown_rejected::<CatalogScanGrant>(serde_json::to_value(&grant).unwrap(), "");
        assert_unknown_rejected::<CreateTable>(serde_json::to_value(&create).unwrap(), "");
        assert_unknown_rejected::<CreateTable>(serde_json::to_value(&create).unwrap(), "/schema");
        assert_unknown_rejected::<DropTable>(serde_json::to_value(&drop_request).unwrap(), "");
        assert_unknown_rejected::<CommitSnapshot>(serde_json::to_value(&commit).unwrap(), "");
        assert_unknown_rejected::<CommitSnapshot>(
            serde_json::to_value(&commit).unwrap(),
            "/files/0/placement",
        );
        assert_unknown_rejected::<GrantScan>(serde_json::to_value(&grant_request).unwrap(), "");
        assert_unknown_rejected::<RevokeScan>(serde_json::to_value(&revoke_request).unwrap(), "");
    }

    #[test]
    fn rejects_duplicate_table() {
        let mut catalog = InMemoryCatalog::default();

        catalog.create_table(create_table_request()).unwrap();
        let error = catalog.create_table(create_table_request()).unwrap_err();

        assert!(matches!(error, EhdbError::AlreadyExists(_)));
    }

    #[test]
    fn missing_table_is_not_found() {
        let catalog = InMemoryCatalog::default();
        let error = catalog
            .get_table(
                &TenantId::new("tenant-a").unwrap(),
                &NamespaceName::new("system").unwrap(),
                &TableName::new("executions").unwrap(),
            )
            .unwrap_err();

        assert!(matches!(error, EhdbError::NotFound(_)));
    }

    #[test]
    fn commits_and_reads_table_snapshot() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();
        let snapshot = catalog
            .commit_snapshot(commit_snapshot_request(table.id.clone(), "snapshot-0001"))
            .unwrap();

        assert_eq!(snapshot.table_id, table.id);
        assert_eq!(snapshot.files.len(), 1);
        assert_eq!(catalog.snapshot_count(), 1);
        assert_eq!(
            catalog
                .latest_snapshot(&table.tenant, &table.namespace, &table.id)
                .unwrap()
                .id,
            snapshot.id
        );
        assert_eq!(
            catalog
                .get_snapshot(
                    &table.tenant,
                    &table.namespace,
                    &table.id,
                    &SnapshotId::new("snapshot-0001").unwrap()
                )
                .unwrap()
                .files[0]
                .len,
            128
        );
    }

    #[test]
    fn rejects_snapshot_files_outside_the_table_path() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();
        let mut request = commit_snapshot_request(table.id.clone(), "snapshot-0001");
        request.files.push(object_ref(
            "tenant-a/system/tables/another-table/snapshots/snapshot-0001/part-001.arrow",
        ));

        let error = catalog.commit_snapshot(request).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidState(_)));
        assert_eq!(catalog.snapshot_count(), 0);

        let table_path_only = CommitSnapshot {
            files: vec![object_ref(&format!("tenant-a/system/tables/{}", table.id))],
            ..commit_snapshot_request(table.id, "snapshot-0001")
        };
        assert!(matches!(
            catalog.commit_snapshot(table_path_only).unwrap_err(),
            EhdbError::InvalidState(_)
        ));
    }

    /// noetl/ehdb#456: a deserialized path must not get past the table-prefix
    /// check. Root-escaping values never deserialize; legacy-shaped values
    /// deserialize (old journals must load) but are refused by live commits.
    #[test]
    fn serde_paths_cannot_bypass_the_snapshot_table_prefix() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();
        let request_json = |path: String| {
            let mut value =
                serde_json::to_value(commit_snapshot_request(table.id.clone(), "snapshot-0001"))
                    .unwrap();
            value["files"][0]["path"] = serde_json::json!(path);
            serde_json::from_value::<CommitSnapshot>(value)
        };

        for escaping in [
            "/tmp/x".to_string(),
            "../../x".to_string(),
            format!("tenant-a/system/tables/{}/../../escape", table.id),
            format!(
                "tenant-a/system/tables/{}/snapshots/../../../../x",
                table.id
            ),
        ] {
            assert!(request_json(escaping.clone()).is_err(), "{escaping}");
        }

        for legacy_shaped in [
            "a//b".to_string(),
            format!("tenant-a/system/tables/{}//part.arrow", table.id),
            format!("tenant-a/system/tables/{}/./part.arrow", table.id),
            format!("tenant-a/system/tables/{}/snapshots/", table.id),
        ] {
            let request = request_json(legacy_shaped.clone()).unwrap();
            let error = catalog.commit_snapshot(request.clone()).unwrap_err();
            assert!(
                matches!(error, EhdbError::Storage(_)),
                "{legacy_shaped}: {error:?}"
            );
            assert_eq!(catalog.snapshot_count(), 0);
        }

        // Replay keeps accepting a legacy-shaped path already in a journal.
        let replayed =
            request_json(format!("tenant-a/system/tables/{}/./part.arrow", table.id)).unwrap();
        catalog.commit_replayed_snapshot(replayed).unwrap();
        assert_eq!(catalog.snapshot_count(), 1);
    }

    #[test]
    fn rejects_snapshot_for_missing_table_empty_files_and_duplicates() {
        let mut catalog = InMemoryCatalog::default();
        let missing = commit_snapshot_request(TableId::new("missing").unwrap(), "snapshot-0001");
        assert!(matches!(
            catalog.commit_snapshot(missing).unwrap_err(),
            EhdbError::NotFound(_)
        ));

        let table = catalog.create_table(create_table_request()).unwrap();
        let mut empty = commit_snapshot_request(table.id.clone(), "snapshot-0001");
        empty.files.clear();
        assert!(matches!(
            catalog.commit_snapshot(empty).unwrap_err(),
            EhdbError::InvalidState(_)
        ));

        catalog
            .commit_snapshot(commit_snapshot_request(table.id.clone(), "snapshot-0001"))
            .unwrap();
        assert!(matches!(
            catalog
                .commit_snapshot(commit_snapshot_request(table.id, "snapshot-0001"))
                .unwrap_err(),
            EhdbError::InvalidState(_)
        ));
    }

    #[test]
    fn enforces_snapshot_parent_chain() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();
        let first = catalog
            .commit_snapshot(commit_snapshot_request(table.id.clone(), "snapshot-0001"))
            .unwrap();

        let wrong_parent = CommitSnapshot {
            parent_snapshot: None,
            ..commit_snapshot_request(table.id.clone(), "snapshot-0002")
        };
        assert!(matches!(
            catalog.commit_snapshot(wrong_parent).unwrap_err(),
            EhdbError::InvalidState(_)
        ));

        let second = CommitSnapshot {
            parent_snapshot: Some(first.id.clone()),
            ..commit_snapshot_request(table.id.clone(), "snapshot-0002")
        };
        let committed = catalog.commit_snapshot(second).unwrap();

        assert_eq!(committed.parent, Some(first.id));
        assert_eq!(
            catalog
                .latest_snapshot(&table.tenant, &table.namespace, &table.id)
                .unwrap()
                .id,
            SnapshotId::new("snapshot-0002").unwrap()
        );
    }

    #[test]
    fn grants_and_checks_table_scan_access() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();
        let principal = PrincipalId::new("worker-system").unwrap();

        let grant = catalog
            .grant_scan(grant_scan_request(table.id.clone(), principal.as_str()))
            .unwrap();

        assert_eq!(grant.table_id, table.id);
        assert_eq!(grant.principal, principal);
        assert_eq!(catalog.scan_grant_count(), 1);
        assert!(catalog.can_scan(&table.tenant, &table.namespace, &table.id, &grant.principal));
        assert!(!catalog.can_scan(
            &table.tenant,
            &table.namespace,
            &table.id,
            &PrincipalId::new("worker-other").unwrap()
        ));
    }

    #[test]
    fn revokes_table_scan_access() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();
        let principal = PrincipalId::new("worker-system").unwrap();
        catalog
            .grant_scan(grant_scan_request(table.id.clone(), principal.as_str()))
            .unwrap();

        let revoked = catalog
            .revoke_scan(revoke_scan_request(table.id.clone(), principal.as_str()))
            .unwrap();

        assert_eq!(revoked.principal, principal);
        assert_eq!(catalog.scan_grant_count(), 0);
        assert!(!catalog.can_scan(&table.tenant, &table.namespace, &table.id, &principal));
        assert!(matches!(
            catalog
                .revoke_scan(revoke_scan_request(table.id, principal.as_str()))
                .unwrap_err(),
            EhdbError::NotFound(_)
        ));
    }

    #[test]
    fn drops_table_and_its_snapshots_and_grants() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();
        catalog
            .commit_snapshot(commit_snapshot_request(table.id.clone(), "snapshot-0001"))
            .unwrap();
        catalog
            .grant_scan(grant_scan_request(table.id.clone(), "worker-system"))
            .unwrap();

        let dropped = catalog
            .drop_table(drop_table_request(table.id.clone()))
            .unwrap();

        assert_eq!(dropped, table);
        assert_eq!(catalog.table_count(), 0);
        assert_eq!(catalog.snapshot_count(), 0);
        assert_eq!(catalog.scan_grant_count(), 0);
        assert!(matches!(
            catalog
                .drop_table(drop_table_request(table.id))
                .unwrap_err(),
            EhdbError::NotFound(_)
        ));
    }

    /// noetl/ehdb#456: a recreated table gets the same `TableId`, and the
    /// dropped incarnation's objects stay in the store, so snapshot ids are
    /// unique across incarnations.
    #[test]
    fn recreated_table_never_reuses_a_dropped_incarnations_snapshot_id() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();
        catalog
            .commit_snapshot(commit_snapshot_request(table.id.clone(), "snapshot-0001"))
            .unwrap();
        catalog
            .drop_table(drop_table_request(table.id.clone()))
            .unwrap();

        let recreated = catalog.create_table(create_table_request()).unwrap();
        assert_eq!(recreated.id, table.id);
        let (tenant, namespace) = (recreated.tenant.clone(), recreated.namespace.clone());
        let reused = SnapshotId::new("snapshot-0001").unwrap();
        assert!(catalog.is_snapshot_id_used(&tenant, &namespace, &recreated.id, &reused));

        let error = catalog
            .commit_snapshot(commit_snapshot_request(
                recreated.id.clone(),
                "snapshot-0001",
            ))
            .unwrap_err();
        assert!(matches!(error, EhdbError::AlreadyExists(_)), "{error:?}");
        assert_eq!(catalog.snapshot_count(), 0);

        let minted = catalog
            .mint_snapshot_id(&tenant, &namespace, &recreated.id)
            .unwrap();
        assert_eq!(minted.as_str(), "snapshot-0002");
        catalog
            .commit_snapshot(commit_snapshot_request(
                recreated.id.clone(),
                minted.as_str(),
            ))
            .unwrap();
        assert_eq!(
            catalog
                .latest_snapshot(&tenant, &namespace, &recreated.id)
                .unwrap()
                .id,
            minted
        );
        assert_eq!(
            catalog
                .mint_snapshot_id(&tenant, &namespace, &recreated.id)
                .unwrap()
                .as_str(),
            "snapshot-0003"
        );
    }

    /// `mint_snapshot_id` probes from `snapshot-0001` for the first id not
    /// used by any incarnation, so it fills gaps left by caller-chosen ids
    /// and skips ids used by live and dropped incarnations alike.
    #[test]
    fn mint_snapshot_id_returns_the_first_unused_id() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();
        let (tenant, namespace) = (table.tenant.clone(), table.namespace.clone());
        let mint = |catalog: &InMemoryCatalog| {
            catalog
                .mint_snapshot_id(&tenant, &namespace, &table.id)
                .unwrap()
                .as_str()
                .to_string()
        };
        assert_eq!(mint(&catalog), "snapshot-0001");

        catalog
            .commit_snapshot(commit_snapshot_request(table.id.clone(), "snapshot-0002"))
            .unwrap();
        assert_eq!(mint(&catalog), "snapshot-0001");

        let mut fill_gap = commit_snapshot_request(table.id.clone(), "snapshot-0001");
        fill_gap.parent_snapshot = Some(SnapshotId::new("snapshot-0002").unwrap());
        catalog.commit_snapshot(fill_gap).unwrap();
        assert_eq!(mint(&catalog), "snapshot-0003");

        // Dropped incarnation: 0001 and 0002 are retired, not free.
        catalog
            .drop_table(drop_table_request(table.id.clone()))
            .unwrap();
        catalog.create_table(create_table_request()).unwrap();
        assert_eq!(mint(&catalog), "snapshot-0003");
        catalog
            .commit_snapshot(commit_snapshot_request(table.id.clone(), "snapshot-0004"))
            .unwrap();
        assert_eq!(mint(&catalog), "snapshot-0003");
    }

    /// Replay never refuses history: a journal that already reused an id after
    /// a drop still loads.
    #[test]
    fn replay_accepts_a_reused_snapshot_id_after_drop() {
        let mut catalog = InMemoryCatalog::default();
        let table = catalog.create_table(create_table_request()).unwrap();
        catalog
            .commit_replayed_snapshot(commit_snapshot_request(table.id.clone(), "snapshot-0001"))
            .unwrap();
        catalog
            .drop_table(drop_table_request(table.id.clone()))
            .unwrap();
        let recreated = catalog.create_table(create_table_request()).unwrap();

        catalog
            .commit_replayed_snapshot(commit_snapshot_request(recreated.id, "snapshot-0001"))
            .unwrap();

        assert_eq!(catalog.snapshot_count(), 1);
    }

    #[test]
    fn rejects_scan_grants_for_missing_tables_and_duplicates() {
        let mut catalog = InMemoryCatalog::default();
        let missing = grant_scan_request(TableId::new("missing").unwrap(), "worker-system");
        assert!(matches!(
            catalog.grant_scan(missing).unwrap_err(),
            EhdbError::NotFound(_)
        ));

        let table = catalog.create_table(create_table_request()).unwrap();
        catalog
            .grant_scan(grant_scan_request(table.id.clone(), "worker-system"))
            .unwrap();
        assert!(matches!(
            catalog
                .grant_scan(grant_scan_request(table.id, "worker-system"))
                .unwrap_err(),
            EhdbError::AlreadyExists(_)
        ));
    }
}
