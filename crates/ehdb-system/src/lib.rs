use std::{
    collections::BTreeMap,
    fmt,
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

use ehdb_core::{EhdbError, NamespaceName, Result, TenantId, TransactionId};
use ehdb_storage::ObjectPath;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SystemLibraryPath(String);

impl SystemLibraryPath {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= 256
            && !value.starts_with('/')
            && !value.contains("..")
            && value
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '/' | '_' | '-' | '.'));

        if valid {
            Ok(Self(value))
        } else {
            Err(EhdbError::InvalidIdentifier(value))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SystemLibraryPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EnvironmentName(String);

impl EnvironmentName {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= 128
            && value
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'));

        if valid {
            Ok(Self(value))
        } else {
            Err(EhdbError::InvalidIdentifier(value))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for EnvironmentName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ReleaseChannel(String);

impl ReleaseChannel {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= 64
            && value
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-'));

        if valid {
            Ok(Self(value))
        } else {
            Err(EhdbError::InvalidIdentifier(value))
        }
    }

    pub fn stable() -> Self {
        Self("stable".to_string())
    }

    pub fn canary() -> Self {
        Self("canary".to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ReleaseChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ModuleDigest(String);

impl ModuleDigest {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        let hex = value.strip_prefix("sha256:").unwrap_or("");
        let valid = hex.len() == 64 && hex.chars().all(|ch| ch.is_ascii_hexdigit());

        if valid {
            Ok(Self(value.to_ascii_lowercase()))
        } else {
            Err(EhdbError::InvalidIdentifier(value))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ModuleDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SystemLibraryRevision(u32);

impl SystemLibraryRevision {
    pub fn new(value: u32) -> Result<Self> {
        if value == 0 {
            Err(EhdbError::InvalidState(
                "system library revision must be greater than zero".to_string(),
            ))
        } else {
            Ok(Self(value))
        }
    }

    pub fn value(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WasmTarget {
    Wasm32UnknownUnknown,
    Wasm32WasiPreview1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SystemCapability {
    EventPublish,
    ObjectPut,
    ResultPut,
    EhdbCatalogRead,
    EhdbCatalogWrite,
    EhdbStreamPublish,
    EhdbRetrievalWrite,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WasmSystemLibrary {
    pub path: SystemLibraryPath,
    pub revision: SystemLibraryRevision,
    pub digest: ModuleDigest,
    pub entry: String,
    pub target: WasmTarget,
    pub object_path: ObjectPath,
    pub byte_len: u64,
    pub capabilities: Vec<SystemCapability>,
    pub created_by: TransactionId,
}

impl WasmSystemLibrary {
    pub fn plugin_ref(&self) -> NoetlWasmPluginRef {
        NoetlWasmPluginRef {
            path: self.path.clone(),
            version: self.revision,
            digest: self.digest.clone(),
            entry: self.entry.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoetlWasmPluginRef {
    pub path: SystemLibraryPath,
    pub version: SystemLibraryRevision,
    pub digest: ModuleDigest,
    pub entry: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishSystemLibrary {
    pub path: SystemLibraryPath,
    pub revision: SystemLibraryRevision,
    pub digest: ModuleDigest,
    pub entry: String,
    pub target: WasmTarget,
    pub object_path: ObjectPath,
    pub byte_len: u64,
    pub capabilities: Vec<SystemCapability>,
    pub transaction_id: TransactionId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindSystemLibrary {
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub environment: EnvironmentName,
    pub channel: ReleaseChannel,
    pub path: SystemLibraryPath,
    pub revision: SystemLibraryRevision,
    pub digest: ModuleDigest,
    pub transaction_id: TransactionId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveSystemLibrary {
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub environment: EnvironmentName,
    pub channel: ReleaseChannel,
    pub path: SystemLibraryPath,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct LibraryKey {
    path: SystemLibraryPath,
    revision: SystemLibraryRevision,
    digest: ModuleDigest,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct BindingKey {
    tenant: TenantId,
    namespace: NamespaceName,
    environment: EnvironmentName,
    channel: ReleaseChannel,
    path: SystemLibraryPath,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SystemLibraryBinding {
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub environment: EnvironmentName,
    pub channel: ReleaseChannel,
    pub path: SystemLibraryPath,
    pub revision: SystemLibraryRevision,
    pub digest: ModuleDigest,
    pub updated_by: TransactionId,
}

#[derive(Debug, Clone, Default)]
pub struct InMemorySystemLibraryCatalog {
    libraries: BTreeMap<LibraryKey, WasmSystemLibrary>,
    bindings: BTreeMap<BindingKey, SystemLibraryBinding>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum SystemLibraryJournalEntry {
    Publish(PublishSystemLibrary),
    Bind(BindSystemLibrary),
}

#[derive(Debug)]
pub struct LocalJsonlSystemLibraryCatalog {
    path: PathBuf,
    inner: InMemorySystemLibraryCatalog,
    /// Applied before the first append; see `ehdb_core::journal::TailRepair`.
    repair: ehdb_core::journal::TailRepair,
}

impl LocalJsonlSystemLibraryCatalog {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let mut inner = InMemorySystemLibraryCatalog::default();

        // A torn final line (a crash mid-append) is skipped and cut off, and a
        // final record missing its newline is terminated, so one crash cannot
        // make the journal unopenable — the #262 rule the transaction log
        // already had, applied here too (noetl/ehdb#426). See
        // `ehdb_core::journal::read_jsonl` for what is and is not tolerated.
        let read = ehdb_core::journal::read_jsonl::<SystemLibraryJournalEntry>(
            &path,
            map_system_library_journal_decode_error,
        )?;
        for (_, entry) in read.entries {
            apply_replayed_journal_entry(&mut inner, entry)?;
        }

        Ok(Self {
            path,
            inner,
            repair: read.repair,
        })
    }

    pub fn publish(&mut self, request: PublishSystemLibrary) -> Result<WasmSystemLibrary> {
        let mut next = self.inner.clone();
        let library = next.publish(request.clone())?;
        self.append_entry_to_disk(&SystemLibraryJournalEntry::Publish(request))?;
        self.inner = next;
        Ok(library)
    }

    pub fn bind(&mut self, request: BindSystemLibrary) -> Result<SystemLibraryBinding> {
        let mut next = self.inner.clone();
        let binding = next.bind(request.clone())?;
        self.append_entry_to_disk(&SystemLibraryJournalEntry::Bind(request))?;
        self.inner = next;
        Ok(binding)
    }

    pub fn resolve(&self, request: ResolveSystemLibrary) -> Result<WasmSystemLibrary> {
        self.inner.resolve(request)
    }

    pub fn binding_count(&self) -> usize {
        self.inner.binding_count()
    }

    pub fn library_count(&self) -> usize {
        self.inner.library_count()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn append_entry_to_disk(&mut self, entry: &SystemLibraryJournalEntry) -> Result<()> {
        // Repair a torn tail left by a crash BEFORE appending, never at
        // open: open is also a read path (noetl/ehdb#426).
        self.repair.apply(&self.path)?;
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).map_err(|err| EhdbError::Storage(err.to_string()))?;
        }

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .map_err(|err| EhdbError::Storage(err.to_string()))?;
        serde_json::to_writer(&mut file, entry)
            .map_err(|err| EhdbError::Storage(err.to_string()))?;
        file.write_all(b"\n")
            .map_err(|err| EhdbError::Storage(err.to_string()))?;
        file.sync_data()
            .map_err(|err| EhdbError::Storage(err.to_string()))?;
        Ok(())
    }
}

fn apply_replayed_journal_entry(
    inner: &mut InMemorySystemLibraryCatalog,
    entry: SystemLibraryJournalEntry,
) -> Result<()> {
    match entry {
        SystemLibraryJournalEntry::Publish(request) => inner.publish_replayed(request).map(|_| ()),
        SystemLibraryJournalEntry::Bind(request) => inner.bind(request).map(|_| ()),
    }
}

fn map_system_library_journal_decode_error(line: usize, err: serde_json::Error) -> EhdbError {
    let message = err.to_string();
    if let Some(value) = message.strip_prefix("invalid identifier: ") {
        let value = value
            .rsplit_once(" at line ")
            .map_or(value, |(identifier, _)| identifier);
        EhdbError::InvalidIdentifier(value.to_string())
    } else {
        EhdbError::Storage(format!(
            "invalid system library journal record at line {line}: {err}"
        ))
    }
}

impl InMemorySystemLibraryCatalog {
    pub fn publish(&mut self, request: PublishSystemLibrary) -> Result<WasmSystemLibrary> {
        self.publish_inner(request, false)
    }

    /// Restore a library from a journal written before object-path validation
    /// was tightened. New publications must use [`Self::publish`].
    #[doc(hidden)]
    pub fn publish_replayed(&mut self, request: PublishSystemLibrary) -> Result<WasmSystemLibrary> {
        self.publish_inner(request, true)
    }

    fn publish_inner(
        &mut self,
        request: PublishSystemLibrary,
        allow_legacy_object_path: bool,
    ) -> Result<WasmSystemLibrary> {
        validate_publish_request(&request, allow_legacy_object_path)?;
        if request.entry.is_empty() {
            return Err(EhdbError::InvalidIdentifier(
                "system library entry export is required".to_string(),
            ));
        }
        if request.byte_len == 0 {
            return Err(EhdbError::InvalidState(
                "system library byte length must be greater than zero".to_string(),
            ));
        }
        if request.capabilities.is_empty() {
            return Err(EhdbError::InvalidState(
                "system library requires at least one host capability".to_string(),
            ));
        }

        let key = LibraryKey {
            path: request.path.clone(),
            revision: request.revision,
            digest: request.digest.clone(),
        };
        if self.libraries.contains_key(&key) {
            return Err(EhdbError::AlreadyExists(format!(
                "{}@{}#{}",
                key.path,
                key.revision.value(),
                key.digest
            )));
        }

        let library = WasmSystemLibrary {
            path: request.path,
            revision: request.revision,
            digest: request.digest,
            entry: request.entry,
            target: request.target,
            object_path: request.object_path,
            byte_len: request.byte_len,
            capabilities: request.capabilities,
            created_by: request.transaction_id,
        };
        self.libraries.insert(key, library.clone());
        Ok(library)
    }

    pub fn bind(&mut self, request: BindSystemLibrary) -> Result<SystemLibraryBinding> {
        validate_bind_request(&request)?;
        self.library(&request.path, request.revision, &request.digest)?;
        let key = BindingKey {
            tenant: request.tenant.clone(),
            namespace: request.namespace.clone(),
            environment: request.environment.clone(),
            channel: request.channel.clone(),
            path: request.path.clone(),
        };
        let binding = SystemLibraryBinding {
            tenant: request.tenant,
            namespace: request.namespace,
            environment: request.environment,
            channel: request.channel,
            path: request.path,
            revision: request.revision,
            digest: request.digest,
            updated_by: request.transaction_id,
        };
        self.bindings.insert(key, binding.clone());
        Ok(binding)
    }

    pub fn resolve(&self, request: ResolveSystemLibrary) -> Result<WasmSystemLibrary> {
        let key = BindingKey {
            tenant: request.tenant,
            namespace: request.namespace,
            environment: request.environment,
            channel: request.channel,
            path: request.path,
        };
        let binding = self.bindings.get(&key).ok_or_else(|| {
            EhdbError::NotFound(format!(
                "{}.{}.{}.{}:{}",
                key.tenant, key.namespace, key.environment, key.channel, key.path
            ))
        })?;
        self.library(&binding.path, binding.revision, &binding.digest)
            .cloned()
    }

    pub fn binding_count(&self) -> usize {
        self.bindings.len()
    }

    pub fn library_count(&self) -> usize {
        self.libraries.len()
    }

    fn library(
        &self,
        path: &SystemLibraryPath,
        revision: SystemLibraryRevision,
        digest: &ModuleDigest,
    ) -> Result<&WasmSystemLibrary> {
        let key = LibraryKey {
            path: path.clone(),
            revision,
            digest: digest.clone(),
        };
        self.libraries
            .get(&key)
            .ok_or_else(|| EhdbError::NotFound(format!("{}@{}#{}", path, revision.value(), digest)))
    }
}

fn validate_publish_request(
    request: &PublishSystemLibrary,
    allow_legacy_object_path: bool,
) -> Result<()> {
    SystemLibraryPath::new(request.path.as_str()).map(|_| ())?;
    SystemLibraryRevision::new(request.revision.value()).map(|_| ())?;
    ModuleDigest::new(request.digest.as_str()).map(|_| ())?;
    if allow_legacy_object_path {
        request.object_path.validate_persisted()?;
    } else {
        ObjectPath::new(request.object_path.as_str()).map(|_| ())?;
    }
    TransactionId::new(request.transaction_id.as_str()).map(|_| ())
}

fn validate_bind_request(request: &BindSystemLibrary) -> Result<()> {
    TenantId::new(request.tenant.as_str()).map(|_| ())?;
    NamespaceName::new(request.namespace.as_str()).map(|_| ())?;
    EnvironmentName::new(request.environment.as_str()).map(|_| ())?;
    ReleaseChannel::new(request.channel.as_str()).map(|_| ())?;
    SystemLibraryPath::new(request.path.as_str()).map(|_| ())?;
    SystemLibraryRevision::new(request.revision.value()).map(|_| ())?;
    ModuleDigest::new(request.digest.as_str()).map(|_| ())?;
    TransactionId::new(request.transaction_id.as_str()).map(|_| ())
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };

    use super::*;

    fn digest(suffix: char) -> ModuleDigest {
        ModuleDigest::new(format!("sha256:{}{}", "a".repeat(63), suffix)).unwrap()
    }

    fn tenant_namespace() -> (TenantId, NamespaceName) {
        (
            TenantId::new("tenant-a").unwrap(),
            NamespaceName::new("system").unwrap(),
        )
    }

    fn temp_log_path(test_name: &str) -> PathBuf {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "ehdb-system-{test_name}-{}-{suffix}.jsonl",
            std::process::id()
        ))
    }

    fn publish_request(path: &str, revision: u32, suffix: char) -> PublishSystemLibrary {
        PublishSystemLibrary {
            path: SystemLibraryPath::new(path).unwrap(),
            revision: SystemLibraryRevision::new(revision).unwrap(),
            digest: digest(suffix),
            entry: "run".to_string(),
            target: WasmTarget::Wasm32UnknownUnknown,
            object_path: ObjectPath::new(format!("system-libraries/{path}/{revision}/module.wasm"))
                .unwrap(),
            byte_len: 128,
            capabilities: vec![SystemCapability::EhdbCatalogWrite],
            transaction_id: TransactionId::new(format!("txn-publish-{revision}-{suffix}")).unwrap(),
        }
    }

    fn bind_request(
        library: &WasmSystemLibrary,
        tenant: TenantId,
        namespace: NamespaceName,
        transaction_id: &str,
    ) -> BindSystemLibrary {
        BindSystemLibrary {
            tenant,
            namespace,
            environment: EnvironmentName::new("kind").unwrap(),
            channel: ReleaseChannel::stable(),
            path: library.path.clone(),
            revision: library.revision,
            digest: library.digest.clone(),
            transaction_id: TransactionId::new(transaction_id).unwrap(),
        }
    }

    fn write_raw_journal(path: &Path, entries: &[serde_json::Value]) {
        let text = entries
            .iter()
            .map(serde_json::Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(path, format!("{text}\n")).unwrap();
    }

    fn publish_entry_json() -> serde_json::Value {
        serde_json::to_value(SystemLibraryJournalEntry::Publish(publish_request(
            "system/catalog/bootstrap",
            1,
            '1',
        )))
        .unwrap()
    }

    fn publish_bind_entry_json() -> (serde_json::Value, serde_json::Value) {
        let (tenant, namespace) = tenant_namespace();
        let mut catalog = InMemorySystemLibraryCatalog::default();
        let publish = publish_request("system/catalog/bootstrap", 1, '1');
        let library = catalog.publish(publish.clone()).unwrap();
        let bind = bind_request(&library, tenant, namespace, "txn-bind-1");

        (
            serde_json::to_value(SystemLibraryJournalEntry::Publish(publish)).unwrap(),
            serde_json::to_value(SystemLibraryJournalEntry::Bind(bind)).unwrap(),
        )
    }

    #[test]
    fn publishes_and_resolves_environment_bound_system_library() {
        let (tenant, namespace) = tenant_namespace();
        let mut catalog = InMemorySystemLibraryCatalog::default();
        let library = catalog
            .publish(publish_request("system/catalog/bootstrap", 1, '1'))
            .unwrap();
        catalog
            .bind(BindSystemLibrary {
                tenant: tenant.clone(),
                namespace: namespace.clone(),
                environment: EnvironmentName::new("kind").unwrap(),
                channel: ReleaseChannel::stable(),
                path: library.path.clone(),
                revision: library.revision,
                digest: library.digest.clone(),
                transaction_id: TransactionId::new("txn-bind-1").unwrap(),
            })
            .unwrap();

        let resolved = catalog
            .resolve(ResolveSystemLibrary {
                tenant,
                namespace,
                environment: EnvironmentName::new("kind").unwrap(),
                channel: ReleaseChannel::stable(),
                path: SystemLibraryPath::new("system/catalog/bootstrap").unwrap(),
            })
            .unwrap();

        assert_eq!(resolved, library);
        assert_eq!(resolved.plugin_ref().version.value(), 1);
    }

    #[test]
    fn rebinds_channel_to_hot_replace_without_semver_churn() {
        let (tenant, namespace) = tenant_namespace();
        let mut catalog = InMemorySystemLibraryCatalog::default();
        let first = catalog
            .publish(publish_request("system/stream/materializer", 1, '1'))
            .unwrap();
        let replacement = catalog
            .publish(publish_request("system/stream/materializer", 2, '2'))
            .unwrap();

        for (library, txn) in [(&first, "txn-bind-1"), (&replacement, "txn-bind-2")] {
            catalog
                .bind(BindSystemLibrary {
                    tenant: tenant.clone(),
                    namespace: namespace.clone(),
                    environment: EnvironmentName::new("gke-prod").unwrap(),
                    channel: ReleaseChannel::stable(),
                    path: library.path.clone(),
                    revision: library.revision,
                    digest: library.digest.clone(),
                    transaction_id: TransactionId::new(txn).unwrap(),
                })
                .unwrap();
        }

        let resolved = catalog
            .resolve(ResolveSystemLibrary {
                tenant,
                namespace,
                environment: EnvironmentName::new("gke-prod").unwrap(),
                channel: ReleaseChannel::stable(),
                path: SystemLibraryPath::new("system/stream/materializer").unwrap(),
            })
            .unwrap();

        assert_eq!(resolved.revision.value(), 2);
        assert_eq!(catalog.library_count(), 2);
        assert_eq!(catalog.binding_count(), 1);
    }

    #[test]
    fn resolves_different_implementations_per_environment() {
        let (tenant, namespace) = tenant_namespace();
        let mut catalog = InMemorySystemLibraryCatalog::default();
        let local = catalog
            .publish(publish_request("system/object/put", 1, '1'))
            .unwrap();
        let cloud = catalog
            .publish(PublishSystemLibrary {
                path: local.path.clone(),
                revision: SystemLibraryRevision::new(2).unwrap(),
                digest: digest('2'),
                entry: "run".to_string(),
                target: WasmTarget::Wasm32WasiPreview1,
                object_path: ObjectPath::new("system-libraries/system/object/put/2/module.wasm")
                    .unwrap(),
                byte_len: 256,
                capabilities: vec![SystemCapability::ObjectPut],
                transaction_id: TransactionId::new("txn-publish-cloud").unwrap(),
            })
            .unwrap();

        for (environment, library, txn) in [
            ("kind", &local, "txn-bind-kind"),
            ("gke-prod", &cloud, "txn-bind-gke"),
        ] {
            catalog
                .bind(BindSystemLibrary {
                    tenant: tenant.clone(),
                    namespace: namespace.clone(),
                    environment: EnvironmentName::new(environment).unwrap(),
                    channel: ReleaseChannel::stable(),
                    path: library.path.clone(),
                    revision: library.revision,
                    digest: library.digest.clone(),
                    transaction_id: TransactionId::new(txn).unwrap(),
                })
                .unwrap();
        }

        let kind = catalog
            .resolve(ResolveSystemLibrary {
                tenant: tenant.clone(),
                namespace: namespace.clone(),
                environment: EnvironmentName::new("kind").unwrap(),
                channel: ReleaseChannel::stable(),
                path: local.path.clone(),
            })
            .unwrap();
        let gke = catalog
            .resolve(ResolveSystemLibrary {
                tenant,
                namespace,
                environment: EnvironmentName::new("gke-prod").unwrap(),
                channel: ReleaseChannel::stable(),
                path: local.path,
            })
            .unwrap();

        assert_eq!(
            kind.object_path.as_str(),
            "system-libraries/system/object/put/1/module.wasm"
        );
        assert_eq!(
            gke.object_path.as_str(),
            "system-libraries/system/object/put/2/module.wasm"
        );
    }

    #[test]
    fn rejects_invalid_paths_digests_and_unpublished_bindings() {
        assert!(SystemLibraryPath::new("../escape").is_err());
        assert!(SystemLibraryPath::new("/absolute").is_err());
        assert!(ModuleDigest::new("sha256:not-hex").is_err());
        assert!(SystemLibraryRevision::new(0).is_err());

        let (tenant, namespace) = tenant_namespace();
        let mut catalog = InMemorySystemLibraryCatalog::default();
        let error = catalog
            .bind(BindSystemLibrary {
                tenant,
                namespace,
                environment: EnvironmentName::new("kind").unwrap(),
                channel: ReleaseChannel::stable(),
                path: SystemLibraryPath::new("system/missing").unwrap(),
                revision: SystemLibraryRevision::new(1).unwrap(),
                digest: digest('1'),
                transaction_id: TransactionId::new("txn-bind-missing").unwrap(),
            })
            .unwrap_err();

        assert!(matches!(error, EhdbError::NotFound(_)));
    }

    #[test]
    fn rejects_unknown_system_library_metadata_fields_on_decode() {
        let (tenant, namespace) = tenant_namespace();
        let mut catalog = InMemorySystemLibraryCatalog::default();
        let library = catalog
            .publish(publish_request("system/catalog/bootstrap", 1, '1'))
            .unwrap();
        let binding = catalog
            .bind(bind_request(&library, tenant, namespace, "txn-bind-1"))
            .unwrap();
        let plugin_ref = library.plugin_ref();

        let mut library_json = serde_json::to_value(&library).unwrap();
        library_json
            .as_object_mut()
            .unwrap()
            .insert("unexpected".to_string(), serde_json::json!("field"));
        assert!(serde_json::from_value::<WasmSystemLibrary>(library_json).is_err());

        let mut plugin_ref_json = serde_json::to_value(&plugin_ref).unwrap();
        plugin_ref_json
            .as_object_mut()
            .unwrap()
            .insert("unexpected".to_string(), serde_json::json!("field"));
        assert!(serde_json::from_value::<NoetlWasmPluginRef>(plugin_ref_json).is_err());

        let mut binding_json = serde_json::to_value(&binding).unwrap();
        binding_json
            .as_object_mut()
            .unwrap()
            .insert("unexpected".to_string(), serde_json::json!("field"));
        assert!(serde_json::from_value::<SystemLibraryBinding>(binding_json).is_err());
    }

    /// noetl/ehdb#426: the catalog journal tolerates a torn final line and stays
    /// appendable, like the transaction log (#262).
    #[test]
    fn local_jsonl_catalog_survives_a_torn_tail_and_keeps_appending() {
        use std::io::Write as _;
        let path = temp_log_path("torn-tail");
        let mut catalog = LocalJsonlSystemLibraryCatalog::open(&path).unwrap();
        catalog
            .publish(publish_request("system/catalog/bootstrap", 1, '1'))
            .unwrap();
        drop(catalog);
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{\"Publish\":{\"pa")
            .unwrap();

        let mut catalog = LocalJsonlSystemLibraryCatalog::open(&path)
            .expect("a torn tail must not fail the open");
        catalog
            .publish(publish_request("system/catalog/bootstrap", 2, '2'))
            .unwrap();
        drop(catalog);
        LocalJsonlSystemLibraryCatalog::open(&path).expect("one crash + one append must reopen");
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_catalog_replays_binding_after_reopen() {
        let path = temp_log_path("restart");
        let (tenant, namespace) = tenant_namespace();
        let mut catalog = LocalJsonlSystemLibraryCatalog::open(&path).unwrap();
        let library = catalog
            .publish(publish_request("system/catalog/bootstrap", 1, '1'))
            .unwrap();
        catalog
            .bind(BindSystemLibrary {
                tenant: tenant.clone(),
                namespace: namespace.clone(),
                environment: EnvironmentName::new("kind").unwrap(),
                channel: ReleaseChannel::stable(),
                path: library.path.clone(),
                revision: library.revision,
                digest: library.digest.clone(),
                transaction_id: TransactionId::new("txn-bind-1").unwrap(),
            })
            .unwrap();
        drop(catalog);

        let reopened = LocalJsonlSystemLibraryCatalog::open(&path).unwrap();
        let resolved = reopened
            .resolve(ResolveSystemLibrary {
                tenant,
                namespace,
                environment: EnvironmentName::new("kind").unwrap(),
                channel: ReleaseChannel::stable(),
                path: SystemLibraryPath::new("system/catalog/bootstrap").unwrap(),
            })
            .unwrap();

        assert_eq!(resolved.revision.value(), 1);
        assert_eq!(reopened.path(), path.as_path());
        assert_eq!(reopened.library_count(), 1);
        assert_eq!(reopened.binding_count(), 1);

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_catalog_replays_legacy_object_paths() {
        let path = temp_log_path("legacy-object-path");
        let mut publish = publish_entry_json();
        publish["Publish"]["object_path"] =
            serde_json::json!("system-libraries//catalog/module.wasm");
        write_raw_journal(&path, &[publish]);

        let mut reopened = LocalJsonlSystemLibraryCatalog::open(&path).unwrap();

        assert_eq!(reopened.library_count(), 1);

        // Replay-only: a new publication with a legacy-shaped path (which can
        // arrive via serde, since `ObjectPath` deserializes unvalidated) is
        // still rejected on the reopened catalog and never reaches disk.
        let mut legacy_publish = publish_request("system/catalog/bootstrap", 2, '2');
        let legacy_path = serde_json::json!("system-libraries//catalog/module-2.wasm");
        legacy_publish.object_path = serde_json::from_value(legacy_path).unwrap();
        assert!(reopened.publish(legacy_publish).is_err());
        assert_eq!(reopened.library_count(), 1);
        let after_reject = LocalJsonlSystemLibraryCatalog::open(&path).unwrap();
        assert_eq!(after_reject.library_count(), 1);
        drop(after_reject);

        // Control: the same publication with a strict path is accepted.
        reopened
            .publish(publish_request("system/catalog/bootstrap", 2, '2'))
            .unwrap();
        assert_eq!(reopened.library_count(), 2);

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_catalog_replays_hot_replacement_after_reopen() {
        let path = temp_log_path("hot-replace");
        let (tenant, namespace) = tenant_namespace();
        let mut catalog = LocalJsonlSystemLibraryCatalog::open(&path).unwrap();
        let first = catalog
            .publish(publish_request("system/stream/materializer", 1, '1'))
            .unwrap();
        let replacement = catalog
            .publish(publish_request("system/stream/materializer", 2, '2'))
            .unwrap();

        for (library, txn) in [(&first, "txn-bind-1"), (&replacement, "txn-bind-2")] {
            catalog
                .bind(BindSystemLibrary {
                    tenant: tenant.clone(),
                    namespace: namespace.clone(),
                    environment: EnvironmentName::new("gke-prod").unwrap(),
                    channel: ReleaseChannel::stable(),
                    path: library.path.clone(),
                    revision: library.revision,
                    digest: library.digest.clone(),
                    transaction_id: TransactionId::new(txn).unwrap(),
                })
                .unwrap();
        }
        drop(catalog);

        let reopened = LocalJsonlSystemLibraryCatalog::open(&path).unwrap();
        let resolved = reopened
            .resolve(ResolveSystemLibrary {
                tenant,
                namespace,
                environment: EnvironmentName::new("gke-prod").unwrap(),
                channel: ReleaseChannel::stable(),
                path: SystemLibraryPath::new("system/stream/materializer").unwrap(),
            })
            .unwrap();

        assert_eq!(resolved.revision.value(), 2);
        assert_eq!(reopened.library_count(), 2);
        assert_eq!(reopened.binding_count(), 1);

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_catalog_rejects_invalid_publish_identifiers_on_replay() {
        for (index, (pointer, value, invalid_identifier)) in [
            ("/Publish/path", serde_json::json!("../escape"), true),
            ("/Publish/revision", serde_json::json!(0), false),
            (
                "/Publish/digest",
                serde_json::json!("sha256:not-a-valid-digest"),
                true,
            ),
            (
                "/Publish/object_path",
                serde_json::json!("../unsafe/module.wasm"),
                false,
            ),
            (
                "/Publish/transaction_id",
                serde_json::json!("txn publish bad"),
                true,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let path = temp_log_path(&format!("invalid-publish-{index}"));
            let mut publish = publish_entry_json();
            *publish.pointer_mut(pointer).unwrap() = value;

            write_raw_journal(&path, &[publish]);

            let error = LocalJsonlSystemLibraryCatalog::open(&path).unwrap_err();
            if invalid_identifier {
                assert!(matches!(error, EhdbError::InvalidIdentifier(_)));
            } else {
                assert!(matches!(
                    error,
                    EhdbError::InvalidState(_) | EhdbError::Storage(_)
                ));
            }

            fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn local_jsonl_catalog_rejects_invalid_bind_identifiers_on_replay() {
        for (index, (pointer, value)) in [
            ("/Bind/tenant", serde_json::json!("tenant a")),
            ("/Bind/namespace", serde_json::json!("bad namespace")),
            ("/Bind/environment", serde_json::json!("bad environment")),
            ("/Bind/channel", serde_json::json!("stable.channel")),
            ("/Bind/path", serde_json::json!("../escape")),
            (
                "/Bind/digest",
                serde_json::json!("sha256:not-a-valid-digest"),
            ),
            ("/Bind/transaction_id", serde_json::json!("txn bind bad")),
        ]
        .into_iter()
        .enumerate()
        {
            let path = temp_log_path(&format!("invalid-bind-{index}"));
            let (publish, mut bind) = publish_bind_entry_json();
            *bind.pointer_mut(pointer).unwrap() = value;

            write_raw_journal(&path, &[publish, bind]);

            let error = LocalJsonlSystemLibraryCatalog::open(&path).unwrap_err();

            assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

            fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn local_jsonl_catalog_rejects_unknown_journal_fields_on_replay() {
        for (case, mut entry, pointer) in [
            ("entry", publish_entry_json(), ""),
            ("publish", publish_entry_json(), "/Publish"),
            ("bind", publish_bind_entry_json().1, "/Bind"),
        ] {
            let path = temp_log_path(&format!("unknown-journal-field-{case}"));
            let target = if pointer.is_empty() {
                &mut entry
            } else {
                entry.pointer_mut(pointer).unwrap()
            };
            target
                .as_object_mut()
                .unwrap()
                .insert("unexpected".to_string(), serde_json::json!("field"));

            let entries = if case == "bind" {
                let (publish, _) = publish_bind_entry_json();
                vec![publish, entry]
            } else {
                vec![entry]
            };
            write_raw_journal(&path, &entries);

            assert!(matches!(
                LocalJsonlSystemLibraryCatalog::open(&path).unwrap_err(),
                EhdbError::Storage(_)
            ));

            fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn local_jsonl_catalog_rejects_corrupt_records_on_open() {
        let path = temp_log_path("corrupt");
        fs::write(&path, b"not-json\n").unwrap();

        let error = LocalJsonlSystemLibraryCatalog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::Storage(_)));

        fs::remove_file(path).unwrap();
    }
}
