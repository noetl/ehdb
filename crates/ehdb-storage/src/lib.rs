use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use ehdb_core::{EhdbError, NamespaceName, Result, SnapshotId, TableId, TenantId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// A relative, `/`-separated object key below an object-store root.
///
/// ⚠ Two validation levels (noetl/ehdb#456):
///
/// - **Strict** ([`Self::new`], [`Self::validate_strict`],
///   [`Self::strict_segments`]): non-empty, relative, only `[A-Za-z0-9/_.-]`,
///   no `..` anywhere (not even inside a segment, such as `a..b`), and no
///   empty or `.` segment. Every *live* boundary uses it: new journal
///   appends, catalog snapshot-prefix checks, and every [`LocalObjectStore`]
///   read and write. The strict rule is a subset of the pre-#456 rule, so an
///   older binary can still replay every path a newer one writes.
/// - **Persisted** ([`Self::validate_persisted`], and `Deserialize`): the
///   strict rule, or the pre-#456 rule (relative, no `..` anywhere, same
///   character set), which still allowed empty and `.` segments. Deserializing
///   applies this rule, so a journal written by an older version still loads,
///   yet a deserialized value can never be absolute or contain `..` and so
///   can never name anything outside a store root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ObjectPath(String);

impl<'de> Deserialize<'de> for ObjectPath {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let path = Self(String::deserialize(deserializer)?);
        path.validate_persisted()
            .map_err(|err| serde::de::Error::custom(err.to_string()))?;
        Ok(path)
    }
}

impl ObjectPath {
    pub fn new(path: impl Into<String>) -> Result<Self> {
        let path = path.into();
        let safe = Self::is_safe(&path);

        if safe {
            Ok(Self(path))
        } else {
            Err(EhdbError::Storage(format!("unsafe object path: {path}")))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Re-check this path against the strict rule of [`Self::new`].
    ///
    /// A deserialized path only satisfies the persisted rule; live write and
    /// read boundaries must call this (or [`Self::strict_segments`]).
    pub fn validate_strict(&self) -> Result<()> {
        if Self::is_safe(self.as_str()) {
            Ok(())
        } else {
            Err(EhdbError::Storage(format!(
                "unsafe object path: {}",
                self.as_str()
            )))
        }
    }

    /// The path's `/`-separated segments, after strict validation.
    ///
    /// Prefix checks must compare these segments instead of string prefixes,
    /// so `tenant-a/system/tables/t/../../escape` can never pass as a path
    /// below `tenant-a/system/tables/t/`.
    pub fn strict_segments(&self) -> Result<Vec<&str>> {
        self.validate_strict()?;
        Ok(self.as_str().split('/').collect())
    }

    /// Validate an object path read from persisted data written by an older
    /// EHDB version.
    ///
    /// Older versions allowed empty and `.` segments. Journal replay accepts
    /// those historical values so tightening [`Self::new`] does not make an
    /// existing store unopenable. New callers must use [`Self::new`].
    #[doc(hidden)]
    pub fn validate_persisted(&self) -> Result<()> {
        let path = self.as_str();
        let legacy_safe = !path.is_empty()
            && !path.starts_with('/')
            && !path.contains("..")
            && Self::has_safe_characters(path);

        if Self::is_safe(path) || legacy_safe {
            Ok(())
        } else {
            Err(EhdbError::Storage(format!("unsafe object path: {path}")))
        }
    }

    /// The strict rule. It must stay a subset of the pre-#456 rule (the
    /// legacy branch of [`Self::validate_persisted`]): rejecting `..`
    /// anywhere, not just as a whole segment, keeps every newly written path
    /// replayable by an older binary.
    fn is_safe(path: &str) -> bool {
        !path.is_empty()
            && !path.starts_with('/')
            && !path.contains("..")
            && Self::has_safe_characters(path)
            && path
                .split('/')
                .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
    }

    fn has_safe_characters(path: &str) -> bool {
        path.chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '/' | '_' | '-' | '.'))
    }
}

pub fn table_snapshot_object_path(
    tenant: &TenantId,
    namespace: &NamespaceName,
    table: &TableId,
    snapshot: &SnapshotId,
    file_name: &str,
) -> Result<ObjectPath> {
    validate_file_name(file_name)?;
    ObjectPath::new(format!(
        "{tenant}/{namespace}/tables/{table}/snapshots/{snapshot}/{file_name}"
    ))
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ObjectDigest(String);

impl ObjectDigest {
    pub fn sha256(bytes: &[u8]) -> Self {
        let digest = Sha256::digest(bytes);
        Self(format!("sha256:{digest:x}"))
    }

    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        let valid = value
            .strip_prefix("sha256:")
            .is_some_and(|hex| hex.len() == 64 && hex.chars().all(|ch| ch.is_ascii_hexdigit()));

        if valid {
            Ok(Self(value))
        } else {
            Err(EhdbError::Storage(format!(
                "invalid object digest: {value}"
            )))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CloudProvider {
    Local,
    Aws,
    Gcp,
    Azure,
    S3Compatible,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GeoLocation {
    pub provider: CloudProvider,
    pub region: String,
    pub zone: Option<String>,
}

impl GeoLocation {
    pub fn new(
        provider: CloudProvider,
        region: impl Into<String>,
        zone: Option<impl Into<String>>,
    ) -> Result<Self> {
        let region = region.into();
        validate_placement_component("region", &region)?;
        let zone = zone.map(|zone| zone.into()).transpose_validated("zone")?;

        Ok(Self {
            provider,
            region,
            zone,
        })
    }

    pub fn local_dev() -> Self {
        Self {
            provider: CloudProvider::Local,
            region: "local-dev".to_string(),
            zone: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DataGravityShard(String);

impl DataGravityShard {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_placement_component("data gravity shard", &value)?;
        Ok(Self(value))
    }

    pub fn local_dev() -> Self {
        Self("local-dev".to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectPlacement {
    pub geo: GeoLocation,
    pub data_gravity_shard: DataGravityShard,
}

impl ObjectPlacement {
    pub fn new(geo: GeoLocation, data_gravity_shard: DataGravityShard) -> Self {
        Self {
            geo,
            data_gravity_shard,
        }
    }

    pub fn local_dev() -> Self {
        Self {
            geo: GeoLocation::local_dev(),
            data_gravity_shard: DataGravityShard::local_dev(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlacementRole {
    Primary,
    Replica,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementTarget {
    pub role: PlacementRole,
    pub placement: ObjectPlacement,
}

impl PlacementTarget {
    pub fn primary(placement: ObjectPlacement) -> Self {
        Self {
            role: PlacementRole::Primary,
            placement,
        }
    }

    pub fn replica(placement: ObjectPlacement) -> Self {
        Self {
            role: PlacementRole::Replica,
            placement,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementPolicy {
    minimum_copies: usize,
    targets: Vec<PlacementTarget>,
}

impl PlacementPolicy {
    pub fn new(minimum_copies: usize, targets: Vec<PlacementTarget>) -> Result<Self> {
        if minimum_copies == 0 {
            return Err(EhdbError::Storage(
                "placement policy requires at least one copy".to_string(),
            ));
        }
        if targets.len() < minimum_copies {
            return Err(EhdbError::Storage(format!(
                "placement policy requires {minimum_copies} copies, got {}",
                targets.len()
            )));
        }

        let primary_count = targets
            .iter()
            .filter(|target| target.role == PlacementRole::Primary)
            .count();
        if primary_count != 1 {
            return Err(EhdbError::Storage(format!(
                "placement policy requires exactly one primary, got {primary_count}"
            )));
        }

        let first_shard = targets
            .first()
            .expect("targets length checked by minimum copies")
            .placement
            .data_gravity_shard
            .clone();
        let mut seen = BTreeSet::new();
        for target in &targets {
            if target.placement.data_gravity_shard != first_shard {
                return Err(EhdbError::Storage(format!(
                    "placement policy mixes data gravity shards: expected {}, got {}",
                    first_shard.as_str(),
                    target.placement.data_gravity_shard.as_str()
                )));
            }

            let key = placement_key(&target.placement);
            if !seen.insert(key.clone()) {
                return Err(EhdbError::Storage(format!(
                    "duplicate placement target: {key}"
                )));
            }
        }

        Ok(Self {
            minimum_copies,
            targets,
        })
    }

    pub fn local_dev() -> Self {
        Self {
            minimum_copies: 1,
            targets: vec![PlacementTarget::primary(ObjectPlacement::local_dev())],
        }
    }

    pub fn minimum_copies(&self) -> usize {
        self.minimum_copies
    }

    pub fn targets(&self) -> &[PlacementTarget] {
        &self.targets
    }

    pub fn primary(&self) -> &ObjectPlacement {
        self.targets
            .iter()
            .find(|target| target.role == PlacementRole::Primary)
            .map(|target| &target.placement)
            .expect("placement policy invariant guarantees one primary")
    }

    pub fn data_gravity_shard(&self) -> &DataGravityShard {
        &self.primary().data_gravity_shard
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectRef {
    pub path: ObjectPath,
    pub len: u64,
    pub digest: ObjectDigest,
    pub placement: ObjectPlacement,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectReplica {
    pub path: ObjectPath,
    pub len: u64,
    pub digest: ObjectDigest,
    pub placement: ObjectPlacement,
}

impl From<ObjectRef> for ObjectReplica {
    fn from(object: ObjectRef) -> Self {
        Self {
            path: object.path,
            len: object.len,
            digest: object.digest,
            placement: object.placement,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InMemoryObjectReplicaRegistry {
    replicas: BTreeMap<String, BTreeMap<String, ObjectReplica>>,
}

impl InMemoryObjectReplicaRegistry {
    pub fn register(&mut self, replica: ObjectReplica) -> Result<ObjectReplica> {
        self.validate_against_existing(&replica)?;

        let path_key = replica.path.as_str().to_string();
        let placement_key = placement_key(&replica.placement);
        self.replicas
            .entry(path_key)
            .or_default()
            .entry(placement_key)
            .or_insert_with(|| replica.clone());
        Ok(replica)
    }

    pub fn replicas_for(&self, source: &ObjectRef) -> Result<Vec<ObjectReplica>> {
        let Some(replicas) = self.replicas.get(source.path.as_str()) else {
            return Ok(Vec::new());
        };

        let mut matching = Vec::with_capacity(replicas.len());
        for replica in replicas.values() {
            validate_replica_matches_source(source, replica)?;
            matching.push(replica.clone());
        }
        Ok(matching)
    }

    pub fn plan_replication(
        &self,
        source: &ObjectRef,
        policy: &PlacementPolicy,
    ) -> Result<ReplicationPlan> {
        let replicas = self.replicas_for(source)?;
        plan_replication(source, &replicas, policy)
    }

    pub fn replica_count(&self) -> usize {
        self.replicas.values().map(BTreeMap::len).sum()
    }

    pub fn object_count(&self) -> usize {
        self.replicas.len()
    }

    fn validate_against_existing(&self, replica: &ObjectReplica) -> Result<()> {
        let Some(replicas) = self.replicas.get(replica.path.as_str()) else {
            return Ok(());
        };

        for existing in replicas.values() {
            validate_replica_matches_replica(existing, replica)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ReplicationAction {
    AlreadySatisfied {
        placement: ObjectPlacement,
    },
    CopyNeeded {
        source: ObjectPlacement,
        target: ObjectPlacement,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicationPlan {
    pub object_path: ObjectPath,
    pub digest: ObjectDigest,
    pub actions: Vec<ReplicationAction>,
}

impl ReplicationPlan {
    pub fn is_satisfied(&self) -> bool {
        self.actions
            .iter()
            .all(|action| matches!(action, ReplicationAction::AlreadySatisfied { .. }))
    }

    pub fn copy_count(&self) -> usize {
        self.actions
            .iter()
            .filter(|action| matches!(action, ReplicationAction::CopyNeeded { .. }))
            .count()
    }
}

pub fn plan_replication(
    source: &ObjectRef,
    current_replicas: &[ObjectReplica],
    policy: &PlacementPolicy,
) -> Result<ReplicationPlan> {
    if &source.placement.data_gravity_shard != policy.data_gravity_shard() {
        return Err(EhdbError::Storage(format!(
            "source data gravity shard {} does not match policy shard {}",
            source.placement.data_gravity_shard.as_str(),
            policy.data_gravity_shard().as_str()
        )));
    }

    let mut available = BTreeSet::new();
    available.insert(placement_key(&source.placement));
    for replica in current_replicas {
        validate_replica_matches_source(source, replica)?;
        available.insert(placement_key(&replica.placement));
    }

    let actions = policy
        .targets()
        .iter()
        .map(|target| {
            if available.contains(&placement_key(&target.placement)) {
                ReplicationAction::AlreadySatisfied {
                    placement: target.placement.clone(),
                }
            } else {
                ReplicationAction::CopyNeeded {
                    source: source.placement.clone(),
                    target: target.placement.clone(),
                }
            }
        })
        .collect();

    Ok(ReplicationPlan {
        object_path: source.path.clone(),
        digest: source.digest.clone(),
        actions,
    })
}

pub trait ImmutableObjectStore {
    fn put_if_absent(&self, path: ObjectPath, bytes: &[u8]) -> Result<ObjectRef>;
    fn get(&self, path: &ObjectPath) -> Result<Vec<u8>>;

    fn get_verified(&self, object: &ObjectRef) -> Result<Vec<u8>> {
        let bytes = self.get(&object.path)?;
        verify_object_bytes(object, &bytes)?;
        Ok(bytes)
    }
}

#[derive(Debug, Clone)]
pub struct LocalObjectStore {
    root: PathBuf,
}

impl LocalObjectStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// Map an object path to a file below `root`.
    ///
    /// ⚠ Always strict, even for paths that came from a journal: a
    /// deserialized [`ObjectPath`] only satisfies the persisted rule, and this
    /// is the last point before the filesystem sees it.
    fn resolve(&self, path: &ObjectPath) -> Result<PathBuf> {
        let segments = path.strict_segments()?;
        let mut resolved = self.root.clone();
        resolved.extend(segments.iter().map(Path::new));
        Ok(resolved)
    }
}

impl ImmutableObjectStore for LocalObjectStore {
    fn put_if_absent(&self, path: ObjectPath, bytes: &[u8]) -> Result<ObjectRef> {
        let target = self.resolve(&path)?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).map_err(|err| EhdbError::Storage(err.to_string()))?;
        }

        // ⚠ Write a synced temp file, then publish it with `hard_link`
        // (noetl/ehdb#426). This used to `create_new` the target and write into
        // it unsynced: a crash mid-write left a short object at the final name,
        // and because `create_new` then refuses that name, every later attempt
        // to write the object failed — forever. `hard_link` keeps the
        // create-once guarantee (it fails `AlreadyExists` atomically) while the
        // name only ever points at complete bytes.
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let storage = |err: std::io::Error| EhdbError::Storage(err.to_string());
        let name = target
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let tmp = target.with_file_name(format!(
            ".{name}.{}.{}.tmp",
            std::process::id(),
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let written = (|| -> std::io::Result<()> {
            let mut file = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
            #[cfg(test)]
            if tests::FAIL_NEXT_WRITE_HALFWAY.with(|f| f.replace(false)) {
                file.write_all(&bytes[..bytes.len() / 2])?;
                return Err(std::io::Error::other("injected crash mid-write (test)"));
            }
            file.write_all(bytes)?;
            file.sync_all()
        })();
        if let Err(err) = written {
            let _ = fs::remove_file(&tmp);
            return Err(storage(err));
        }
        let linked = fs::hard_link(&tmp, &target);
        let _ = fs::remove_file(&tmp);
        linked.map_err(storage)?;
        #[cfg(unix)]
        if let Some(parent) = target.parent() {
            fs::File::open(parent)
                .and_then(|d| d.sync_all())
                .map_err(storage)?;
        }

        Ok(ObjectRef {
            path,
            len: bytes.len() as u64,
            digest: ObjectDigest::sha256(bytes),
            placement: ObjectPlacement::local_dev(),
        })
    }

    fn get(&self, path: &ObjectPath) -> Result<Vec<u8>> {
        fs::read(self.resolve(path)?).map_err(|err| EhdbError::Storage(err.to_string()))
    }
}

pub fn verify_object_bytes(object: &ObjectRef, bytes: &[u8]) -> Result<()> {
    if object.len != bytes.len() as u64 {
        return Err(EhdbError::Storage(format!(
            "object {} length mismatch: expected {}, got {}",
            object.path.as_str(),
            object.len,
            bytes.len()
        )));
    }

    let actual = ObjectDigest::sha256(bytes);
    if object.digest != actual {
        return Err(EhdbError::Storage(format!(
            "object {} digest mismatch: expected {}, got {}",
            object.path.as_str(),
            object.digest.as_str(),
            actual.as_str()
        )));
    }

    Ok(())
}

fn validate_file_name(file_name: &str) -> Result<()> {
    let valid = !file_name.is_empty()
        && !file_name.contains('/')
        && !file_name.contains("..")
        && file_name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'));

    if valid {
        Ok(())
    } else {
        Err(EhdbError::Storage(format!(
            "unsafe object file name: {file_name}"
        )))
    }
}

trait OptionalPlacementComponent {
    fn transpose_validated(self, label: &str) -> Result<Option<String>>;
}

impl OptionalPlacementComponent for Option<String> {
    fn transpose_validated(self, label: &str) -> Result<Option<String>> {
        self.map(|value| {
            validate_placement_component(label, &value)?;
            Ok(value)
        })
        .transpose()
    }
}

fn validate_placement_component(label: &str, value: &str) -> Result<()> {
    let valid = !value.is_empty()
        && value.len() <= 128
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'));

    if valid {
        Ok(())
    } else {
        Err(EhdbError::Storage(format!(
            "invalid {label} placement component: {value}"
        )))
    }
}

fn placement_key(placement: &ObjectPlacement) -> String {
    let provider = match placement.geo.provider {
        CloudProvider::Local => "local",
        CloudProvider::Aws => "aws",
        CloudProvider::Gcp => "gcp",
        CloudProvider::Azure => "azure",
        CloudProvider::S3Compatible => "s3-compatible",
    };
    let zone = placement.geo.zone.as_deref().unwrap_or("-");
    format!(
        "{provider}/{}/{zone}/{}",
        placement.geo.region,
        placement.data_gravity_shard.as_str()
    )
}

fn validate_replica_matches_source(source: &ObjectRef, replica: &ObjectReplica) -> Result<()> {
    if replica.path != source.path {
        return Err(EhdbError::Storage(format!(
            "replica path mismatch: expected {}, got {}",
            source.path.as_str(),
            replica.path.as_str()
        )));
    }
    if replica.digest != source.digest {
        return Err(EhdbError::Storage(format!(
            "replica {} digest mismatch: expected {}, got {}",
            replica.path.as_str(),
            source.digest.as_str(),
            replica.digest.as_str()
        )));
    }
    if replica.len != source.len {
        return Err(EhdbError::Storage(format!(
            "replica {} length mismatch: expected {}, got {}",
            replica.path.as_str(),
            source.len,
            replica.len
        )));
    }
    if replica.placement.data_gravity_shard != source.placement.data_gravity_shard {
        return Err(EhdbError::Storage(format!(
            "replica {} shard mismatch: expected {}, got {}",
            replica.path.as_str(),
            source.placement.data_gravity_shard.as_str(),
            replica.placement.data_gravity_shard.as_str()
        )));
    }
    Ok(())
}

fn validate_replica_matches_replica(
    existing: &ObjectReplica,
    incoming: &ObjectReplica,
) -> Result<()> {
    if incoming.digest != existing.digest {
        return Err(EhdbError::Storage(format!(
            "replica {} digest mismatch: expected {}, got {}",
            incoming.path.as_str(),
            existing.digest.as_str(),
            incoming.digest.as_str()
        )));
    }
    if incoming.len != existing.len {
        return Err(EhdbError::Storage(format!(
            "replica {} length mismatch: expected {}, got {}",
            incoming.path.as_str(),
            existing.len,
            incoming.len
        )));
    }
    if incoming.placement.data_gravity_shard != existing.placement.data_gravity_shard {
        return Err(EhdbError::Storage(format!(
            "replica {} shard mismatch: expected {}, got {}",
            incoming.path.as_str(),
            existing.placement.data_gravity_shard.as_str(),
            incoming.placement.data_gravity_shard.as_str()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    fn ids() -> (TenantId, NamespaceName, TableId, SnapshotId) {
        (
            TenantId::new("tenant-a").unwrap(),
            NamespaceName::new("system").unwrap(),
            TableId::new("tenant-a_system_executions").unwrap(),
            SnapshotId::new("snapshot-0001").unwrap(),
        )
    }

    static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_root() -> PathBuf {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let counter = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "ehdb-storage-test-{}-{suffix}-{counter}",
            std::process::id()
        ))
    }

    #[test]
    fn writes_and_reads_immutable_object() {
        let root = temp_root();
        let store = LocalObjectStore::new(&root);
        let path = ObjectPath::new("tenant-a/system/executions/part-000.arrow").unwrap();

        let object = store
            .put_if_absent(path.clone(), b"arrow-ipc-placeholder")
            .unwrap();
        let bytes = store.get(&path).unwrap();

        assert_eq!(object.len, 21);
        assert_eq!(
            object.digest.as_str(),
            "sha256:f68b244fda3e7892b47146526f23ffd069dafb2ebba67ea8cb4f04c72da212dd"
        );
        assert_eq!(object.placement.geo.provider, CloudProvider::Local);
        assert_eq!(object.placement.geo.region, "local-dev");
        assert_eq!(object.placement.data_gravity_shard.as_str(), "local-dev");
        assert_eq!(bytes, b"arrow-ipc-placeholder");
        assert_eq!(
            store.get_verified(&object).unwrap(),
            b"arrow-ipc-placeholder"
        );

        fs::remove_dir_all(root).unwrap();
    }

    thread_local! {
        /// Test-only seam: the next `put_if_absent` **on this thread** writes
        /// half its bytes, then fails — what a crash mid-write leaves behind.
        /// Thread-local so parallel tests cannot consume each other's arming.
        pub(super) static FAIL_NEXT_WRITE_HALFWAY: std::cell::Cell<bool> =
            const { std::cell::Cell::new(false) };
    }

    /// noetl/ehdb#426: a write interrupted part-way must not poison the object
    /// name. The old in-place write left the short prefix AT the final name, and
    /// `create_new` then refused that name on every retry — the object could
    /// never be written again.
    #[test]
    fn an_interrupted_write_does_not_block_the_object_forever() {
        let root = temp_root();
        let store = LocalObjectStore::new(&root);
        let path = ObjectPath::new("tenant-a/system/executions/part-001.arrow").unwrap();
        let payload = vec![0x5Au8; 4096];

        FAIL_NEXT_WRITE_HALFWAY.with(|f| f.set(true));
        assert!(store.put_if_absent(path.clone(), &payload).is_err());
        assert!(
            !FAIL_NEXT_WRITE_HALFWAY.with(|f| f.get()),
            "the seam must have fired"
        );
        assert!(
            store.get(&path).is_err(),
            "a partial object is visible at its name"
        );

        let object = store
            .put_if_absent(path.clone(), &payload)
            .expect("the retry must succeed");
        assert_eq!(store.get_verified(&object).unwrap(), payload);
        // Create-once still holds, and nothing is left beside the object.
        assert!(store.put_if_absent(path.clone(), b"other").is_err());
        let names: Vec<String> = fs::read_dir(root.join("tenant-a/system/executions"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["part-001.arrow".to_string()]);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn detects_corrupt_object_bytes_on_verified_read() {
        let root = temp_root();
        let store = LocalObjectStore::new(&root);
        let path = ObjectPath::new("tenant-a/system/executions/part-000.arrow").unwrap();
        let object = store.put_if_absent(path.clone(), b"original").unwrap();

        fs::write(root.join(path.as_str()), b"corrupt").unwrap();
        let error = store.get_verified(&object).unwrap_err();

        assert!(matches!(error, EhdbError::Storage(_)));

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn validates_object_digest_format() {
        assert!(ObjectDigest::new(
            "sha256:6bb42ecc189fbd2b2f20cacb2caec839783454418e9db0e8b929ac1d26d67be2"
        )
        .is_ok());
        assert!(ObjectDigest::new("md5:6bb42ecc").is_err());
        assert!(ObjectDigest::new("sha256:not-hex").is_err());
    }

    fn aws_primary(shard: DataGravityShard) -> ObjectPlacement {
        ObjectPlacement::new(
            GeoLocation::new(CloudProvider::Aws, "us-east-1", Some("use1-az1")).unwrap(),
            shard,
        )
    }

    fn gcp_replica(shard: DataGravityShard) -> ObjectPlacement {
        ObjectPlacement::new(
            GeoLocation::new(CloudProvider::Gcp, "us-central1", Some("us-central1-a")).unwrap(),
            shard,
        )
    }

    fn azure_replica(shard: DataGravityShard) -> ObjectPlacement {
        ObjectPlacement::new(
            GeoLocation::new(CloudProvider::Azure, "eastus", Some("1")).unwrap(),
            shard,
        )
    }

    fn placed_object(path: &str, placement: ObjectPlacement) -> ObjectRef {
        ObjectRef {
            path: ObjectPath::new(path).unwrap(),
            len: 4096,
            digest: ObjectDigest::new(format!("sha256:{}", "b".repeat(64))).unwrap(),
            placement,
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
    fn validates_geo_location_and_data_gravity_shard() {
        let geo = GeoLocation::new(CloudProvider::Aws, "us-east-1", Some("use1-az1")).unwrap();
        let shard = DataGravityShard::new("tenant-a-system").unwrap();
        let placement = ObjectPlacement::new(geo, shard);

        assert_eq!(placement.geo.provider, CloudProvider::Aws);
        assert_eq!(placement.geo.region, "us-east-1");
        assert_eq!(placement.geo.zone.as_deref(), Some("use1-az1"));
        assert_eq!(placement.data_gravity_shard.as_str(), "tenant-a-system");
        assert!(GeoLocation::new(CloudProvider::Gcp, "us east1", None::<String>).is_err());
        assert!(DataGravityShard::new("tenant/a").is_err());
    }

    #[test]
    fn storage_metadata_json_rejects_unknown_fields() {
        let shard = DataGravityShard::new("tenant-a-system").unwrap();
        let source = placed_object(
            "tenant-a/system/table/part-000.arrow",
            aws_primary(shard.clone()),
        );
        let target = gcp_replica(shard.clone());
        let target_ref = placed_object("tenant-a/system/table/part-000.arrow", target.clone());
        let replica: ObjectReplica = target_ref.into();
        let policy = PlacementPolicy::new(
            2,
            vec![
                PlacementTarget::primary(source.placement.clone()),
                PlacementTarget::replica(target.clone()),
            ],
        )
        .unwrap();
        let plan = plan_replication(&source, &[], &policy).unwrap();
        let mut registry = InMemoryObjectReplicaRegistry::default();
        registry.register(source.clone().into()).unwrap();

        assert_unknown_rejected::<GeoLocation>(
            serde_json::to_value(source.placement.geo.clone()).unwrap(),
            "",
        );
        assert_unknown_rejected::<ObjectPlacement>(
            serde_json::to_value(source.placement.clone()).unwrap(),
            "",
        );
        assert_unknown_rejected::<ObjectPlacement>(
            serde_json::to_value(source.placement.clone()).unwrap(),
            "/geo",
        );
        assert_unknown_rejected::<PlacementTarget>(
            serde_json::to_value(PlacementTarget::primary(source.placement.clone())).unwrap(),
            "",
        );
        assert_unknown_rejected::<PlacementTarget>(
            serde_json::to_value(PlacementTarget::primary(source.placement.clone())).unwrap(),
            "/placement",
        );
        assert_unknown_rejected::<PlacementPolicy>(serde_json::to_value(&policy).unwrap(), "");
        assert_unknown_rejected::<PlacementPolicy>(
            serde_json::to_value(&policy).unwrap(),
            "/targets/0",
        );
        assert_unknown_rejected::<ObjectRef>(serde_json::to_value(&source).unwrap(), "");
        assert_unknown_rejected::<ObjectRef>(
            serde_json::to_value(&source).unwrap(),
            "/placement/geo",
        );
        assert_unknown_rejected::<ObjectReplica>(serde_json::to_value(&replica).unwrap(), "");
        assert_unknown_rejected::<ObjectReplica>(
            serde_json::to_value(&replica).unwrap(),
            "/placement",
        );
        assert_unknown_rejected::<InMemoryObjectReplicaRegistry>(
            serde_json::to_value(&registry).unwrap(),
            "",
        );
        assert_unknown_rejected::<ReplicationAction>(
            serde_json::to_value(ReplicationAction::CopyNeeded {
                source: source.placement.clone(),
                target,
            })
            .unwrap(),
            "/CopyNeeded",
        );
        assert_unknown_rejected::<ReplicationPlan>(serde_json::to_value(&plan).unwrap(), "");
        assert_unknown_rejected::<ReplicationPlan>(
            serde_json::to_value(&plan).unwrap(),
            "/actions/1/CopyNeeded/target",
        );
    }

    #[test]
    fn builds_local_dev_placement_policy() {
        let policy = PlacementPolicy::local_dev();

        assert_eq!(policy.minimum_copies(), 1);
        assert_eq!(policy.targets().len(), 1);
        assert_eq!(policy.primary().geo.provider, CloudProvider::Local);
        assert_eq!(policy.data_gravity_shard().as_str(), "local-dev");
    }

    #[test]
    fn validates_multi_region_placement_policy() {
        let shard = DataGravityShard::new("tenant-a-system").unwrap();
        let policy = PlacementPolicy::new(
            3,
            vec![
                PlacementTarget::primary(aws_primary(shard.clone())),
                PlacementTarget::replica(gcp_replica(shard.clone())),
                PlacementTarget::replica(azure_replica(shard.clone())),
            ],
        )
        .unwrap();

        assert_eq!(policy.minimum_copies(), 3);
        assert_eq!(policy.targets().len(), 3);
        assert_eq!(policy.data_gravity_shard().as_str(), "tenant-a-system");
    }

    #[test]
    fn rejects_invalid_placement_policies() {
        let shard = DataGravityShard::new("tenant-a-system").unwrap();
        let primary = PlacementTarget::primary(aws_primary(shard.clone()));
        let replica = PlacementTarget::replica(gcp_replica(shard));

        assert!(PlacementPolicy::new(0, vec![primary.clone()]).is_err());
        assert!(PlacementPolicy::new(3, vec![primary.clone(), replica.clone()]).is_err());
        assert!(PlacementPolicy::new(1, vec![replica.clone()]).is_err());
        assert!(PlacementPolicy::new(1, vec![primary.clone(), primary.clone()]).is_err());
        assert!(PlacementPolicy::new(2, vec![primary.clone(), primary.clone()]).is_err());

        let other_shard_replica = PlacementTarget::replica(ObjectPlacement::new(
            GeoLocation::new(CloudProvider::Azure, "eastus", Some("1")).unwrap(),
            DataGravityShard::new("tenant-b-system").unwrap(),
        ));
        assert!(PlacementPolicy::new(2, vec![primary, other_shard_replica]).is_err());
    }

    #[test]
    fn plans_missing_replication_targets() {
        let shard = DataGravityShard::new("tenant-a-system").unwrap();
        let source = placed_object(
            "tenant-a/system/table/part-000.arrow",
            aws_primary(shard.clone()),
        );
        let policy = PlacementPolicy::new(
            3,
            vec![
                PlacementTarget::primary(aws_primary(shard.clone())),
                PlacementTarget::replica(gcp_replica(shard.clone())),
                PlacementTarget::replica(azure_replica(shard)),
            ],
        )
        .unwrap();

        let plan = plan_replication(&source, &[], &policy).unwrap();

        assert!(!plan.is_satisfied());
        assert_eq!(plan.copy_count(), 2);
        assert!(matches!(
            plan.actions[0],
            ReplicationAction::AlreadySatisfied { .. }
        ));
        assert!(matches!(
            plan.actions[1],
            ReplicationAction::CopyNeeded { .. }
        ));
        assert!(matches!(
            plan.actions[2],
            ReplicationAction::CopyNeeded { .. }
        ));
    }

    #[test]
    fn recognizes_satisfied_replication_policy() {
        let shard = DataGravityShard::new("tenant-a-system").unwrap();
        let source = placed_object(
            "tenant-a/system/table/part-000.arrow",
            aws_primary(shard.clone()),
        );
        let gcp = placed_object(
            "tenant-a/system/table/part-000.arrow",
            gcp_replica(shard.clone()),
        );
        let azure = placed_object(
            "tenant-a/system/table/part-000.arrow",
            azure_replica(shard.clone()),
        );
        let policy = PlacementPolicy::new(
            3,
            vec![
                PlacementTarget::primary(aws_primary(shard.clone())),
                PlacementTarget::replica(gcp_replica(shard.clone())),
                PlacementTarget::replica(azure_replica(shard)),
            ],
        )
        .unwrap();

        let plan = plan_replication(&source, &[gcp.into(), azure.into()], &policy).unwrap();

        assert!(plan.is_satisfied());
        assert_eq!(plan.copy_count(), 0);
    }

    #[test]
    fn rejects_replication_plan_with_mismatched_replicas() {
        let shard = DataGravityShard::new("tenant-a-system").unwrap();
        let source = placed_object(
            "tenant-a/system/table/part-000.arrow",
            aws_primary(shard.clone()),
        );
        let mut bad_replica = placed_object(
            "tenant-a/system/table/part-000.arrow",
            gcp_replica(shard.clone()),
        );
        bad_replica.digest = ObjectDigest::new(format!("sha256:{}", "c".repeat(64))).unwrap();
        let policy = PlacementPolicy::new(
            2,
            vec![
                PlacementTarget::primary(aws_primary(shard.clone())),
                PlacementTarget::replica(gcp_replica(shard)),
            ],
        )
        .unwrap();

        assert!(plan_replication(&source, &[bad_replica.into()], &policy).is_err());

        let other_shard_source = placed_object(
            "tenant-a/system/table/part-000.arrow",
            aws_primary(DataGravityShard::new("tenant-b-system").unwrap()),
        );
        assert!(plan_replication(&other_shard_source, &[], &policy).is_err());
    }

    #[test]
    fn replica_registry_tracks_replicas_idempotently() {
        let shard = DataGravityShard::new("tenant-a-system").unwrap();
        let source = placed_object(
            "tenant-a/system/table/part-000.arrow",
            aws_primary(shard.clone()),
        );
        let replica = ObjectReplica {
            path: source.path.clone(),
            len: source.len,
            digest: source.digest.clone(),
            placement: gcp_replica(shard),
        };
        let mut registry = InMemoryObjectReplicaRegistry::default();

        registry.register(replica.clone()).unwrap();
        registry.register(replica).unwrap();

        assert_eq!(registry.object_count(), 1);
        assert_eq!(registry.replica_count(), 1);
        assert_eq!(registry.replicas_for(&source).unwrap().len(), 1);
    }

    #[test]
    fn replica_registry_rejects_conflicting_metadata() {
        let shard = DataGravityShard::new("tenant-a-system").unwrap();
        let source = placed_object(
            "tenant-a/system/table/part-000.arrow",
            aws_primary(shard.clone()),
        );
        let mut registry = InMemoryObjectReplicaRegistry::default();
        registry.register(source.clone().into()).unwrap();

        let mut bad_digest: ObjectReplica = placed_object(
            "tenant-a/system/table/part-000.arrow",
            gcp_replica(shard.clone()),
        )
        .into();
        bad_digest.digest = ObjectDigest::new(format!("sha256:{}", "c".repeat(64))).unwrap();
        assert!(registry.register(bad_digest).is_err());

        let mut bad_len: ObjectReplica = placed_object(
            "tenant-a/system/table/part-000.arrow",
            gcp_replica(shard.clone()),
        )
        .into();
        bad_len.len += 1;
        assert!(registry.register(bad_len).is_err());

        let bad_shard: ObjectReplica = placed_object(
            "tenant-a/system/table/part-000.arrow",
            gcp_replica(DataGravityShard::new("tenant-b-system").unwrap()),
        )
        .into();
        assert!(registry.register(bad_shard).is_err());
    }

    #[test]
    fn replica_registry_feeds_replication_planning() {
        let shard = DataGravityShard::new("tenant-a-system").unwrap();
        let source = placed_object(
            "tenant-a/system/table/part-000.arrow",
            aws_primary(shard.clone()),
        );
        let policy = PlacementPolicy::new(
            3,
            vec![
                PlacementTarget::primary(aws_primary(shard.clone())),
                PlacementTarget::replica(gcp_replica(shard.clone())),
                PlacementTarget::replica(azure_replica(shard.clone())),
            ],
        )
        .unwrap();
        let mut registry = InMemoryObjectReplicaRegistry::default();
        registry
            .register(ObjectReplica {
                path: source.path.clone(),
                len: source.len,
                digest: source.digest.clone(),
                placement: gcp_replica(shard),
            })
            .unwrap();

        let plan = registry.plan_replication(&source, &policy).unwrap();

        assert!(!plan.is_satisfied());
        assert_eq!(plan.copy_count(), 1);
        assert!(matches!(
            plan.actions[1],
            ReplicationAction::AlreadySatisfied { .. }
        ));
        assert!(matches!(
            plan.actions[2],
            ReplicationAction::CopyNeeded { .. }
        ));
    }

    #[test]
    fn builds_table_snapshot_object_path() {
        let (tenant, namespace, table, snapshot) = ids();

        let path =
            table_snapshot_object_path(&tenant, &namespace, &table, &snapshot, "part-000.arrow")
                .unwrap();

        assert_eq!(
            path.as_str(),
            "tenant-a/system/tables/tenant-a_system_executions/snapshots/snapshot-0001/part-000.arrow"
        );
        assert!(table_snapshot_object_path(
            &tenant,
            &namespace,
            &table,
            &snapshot,
            "../part.arrow"
        )
        .is_err());
    }

    #[test]
    fn rejects_overwrite() {
        let root = temp_root();
        let store = LocalObjectStore::new(&root);
        let path = ObjectPath::new("tenant-a/system/executions/part-000.arrow").unwrap();

        store.put_if_absent(path.clone(), b"first").unwrap();
        let error = store.put_if_absent(path, b"second").unwrap_err();

        assert!(matches!(error, EhdbError::Storage(_)));

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn rejects_unsafe_object_paths() {
        assert!(ObjectPath::new("../secret").is_err());
        assert!(ObjectPath::new("./secret").is_err());
        assert!(ObjectPath::new("tenant-a/../secret").is_err());
        assert!(ObjectPath::new("tenant-a/./object").is_err());
        assert!(ObjectPath::new("tenant-a//object").is_err());
        assert!(ObjectPath::new("tenant-a/object/").is_err());
        assert!(ObjectPath::new("/absolute/path").is_err());
        assert!(ObjectPath::new("tenant a/object").is_err());
    }

    /// Older binaries reject any path containing `..`, even inside a segment,
    /// and re-validate on replay. A newer binary must never write such a path.
    #[test]
    fn rejects_two_dots_inside_an_object_path_segment() {
        for raw in [
            "tenant-a/system/a..b.arrow",
            "tenant-a/system/part..arrow",
            "a/.../b",
            "a/b..",
            "..a/b",
        ] {
            assert!(ObjectPath::new(raw).is_err(), "{raw:?}");
            let decoded = serde_json::from_value::<ObjectPath>(serde_json::json!(raw));
            assert!(decoded.is_err(), "{raw:?} must not deserialize");
        }

        let (tenant, namespace, table, snapshot) = ids();
        for file_name in ["part..arrow", "...", "a..b"] {
            assert!(
                table_snapshot_object_path(&tenant, &namespace, &table, &snapshot, file_name)
                    .is_err(),
                "{file_name:?}"
            );
        }
    }

    /// The pre-#456 `ObjectPath::new` rule, copied from origin/main. Older
    /// binaries apply it to every path when replaying a journal.
    fn pre_456_object_path_rule(path: &str) -> bool {
        !path.is_empty()
            && !path.starts_with('/')
            && !path.contains("..")
            && path
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '/' | '_' | '-' | '.'))
    }

    /// Downgrade compatibility (noetl/ehdb#456): every path the new live
    /// validator accepts must also pass the old rule, so a store written by
    /// this version stays replayable by an older binary as long as no
    /// `DropTable`/`RevokeScan` record exists. Replay must also stay at least
    /// as permissive as the old rule.
    #[test]
    fn strict_object_path_rule_is_a_subset_of_the_pre_456_rule() {
        let segments = [
            "",
            ".",
            "..",
            "...",
            "a",
            "a.b",
            "a..b",
            "part..arrow",
            ".hidden",
            "trailing.",
            "trailing..",
            "-",
            "_",
            "a-b_c",
            "A9",
            "a b",
            "a\\b",
            "a\0b",
            "é",
        ];
        let mut checked = 0;
        let mut accepted = 0;
        for first in segments {
            for second in segments {
                for third in segments {
                    for candidate in [
                        first.to_string(),
                        format!("{first}/{second}"),
                        format!("/{first}/{second}"),
                        format!("{first}/{second}/{third}"),
                        format!("{first}/{second}/"),
                    ] {
                        checked += 1;
                        if ObjectPath::new(candidate.as_str()).is_ok() {
                            accepted += 1;
                            assert!(
                                pre_456_object_path_rule(&candidate),
                                "{candidate:?} passes the strict rule but an older binary \
                                 would refuse to replay it"
                            );
                            let decoded: ObjectPath =
                                serde_json::from_value(serde_json::json!(candidate)).unwrap();
                            decoded.validate_strict().unwrap();
                        }
                        if pre_456_object_path_rule(&candidate) {
                            serde_json::from_value::<ObjectPath>(serde_json::json!(candidate))
                                .unwrap_or_else(|err| {
                                    panic!("{candidate:?} replayed before #456 but not now: {err}")
                                });
                        }
                    }
                }
            }
        }
        assert!(checked > 10_000 && accepted > 100, "{checked} {accepted}");
    }

    /// noetl/ehdb#456: `Deserialize` must not be a way around `ObjectPath::new`
    /// for anything that could leave a store root.
    #[test]
    fn deserialize_rejects_root_escaping_object_paths() {
        for raw in [
            "/tmp/x",
            "../../x",
            "tenant-a/system/tables/tenant-a_system_executions/../../escape",
            "tenant-a\\..\\escape",
            "tenant-a/\0/x",
            "",
        ] {
            let decoded = serde_json::from_value::<ObjectPath>(serde_json::json!(raw));
            assert!(decoded.is_err(), "{raw:?} must not deserialize");
        }

        let object_ref = serde_json::json!({
            "path": "../../x",
            "len": 1,
            "digest": ObjectDigest::sha256(b"x").as_str(),
            "placement": ObjectPlacement::local_dev(),
        });
        assert!(serde_json::from_value::<ObjectRef>(object_ref).is_err());
    }

    /// Journals written before #456 may hold empty or `.` segments; those
    /// must still deserialize so an existing store keeps loading.
    #[test]
    fn deserialize_accepts_legacy_object_paths() {
        for raw in [
            "tenant-a/system/table/",
            "tenant-a//object",
            "tenant-a/./object",
        ] {
            let decoded: ObjectPath = serde_json::from_value(serde_json::json!(raw)).unwrap();
            assert_eq!(decoded.as_str(), raw);
        }
    }

    #[test]
    fn strict_validation_rejects_legacy_object_paths() {
        for raw in [
            "tenant-a/system/table/",
            "tenant-a//object",
            "tenant-a/./object",
        ] {
            let decoded: ObjectPath = serde_json::from_value(serde_json::json!(raw)).unwrap();
            assert!(decoded.validate_strict().is_err(), "{raw:?}");
            assert!(decoded.strict_segments().is_err(), "{raw:?}");
        }
        let path = ObjectPath::new("tenant-a/system/tables/t/part.arrow").unwrap();
        assert_eq!(
            path.strict_segments().unwrap(),
            ["tenant-a", "system", "tables", "t", "part.arrow"]
        );
    }

    /// The store is the last boundary before the filesystem: even a path that
    /// bypassed every constructor (built here through the private field) must
    /// not read or write outside the configured root.
    #[test]
    fn local_store_never_reads_or_writes_outside_its_root() {
        let base = temp_root();
        let root = base.join("root");
        let outside = base.join("outside");
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("secret.bin"), b"secret").unwrap();
        let store = LocalObjectStore::new(&root);

        let absolute = outside.join("absolute.bin").to_string_lossy().into_owned();
        let mut paths = vec![
            ObjectPath(absolute),
            ObjectPath("../outside/escape.bin".to_string()),
            ObjectPath("tenant-a/system/tables/t/../../../../outside/escape.bin".to_string()),
            ObjectPath("tenant-a\\..\\..\\outside\\escape.bin".to_string()),
            ObjectPath(String::new()),
        ];
        // Legacy shapes are accepted by `Deserialize`, but not by the store.
        for raw in [
            "tenant-a//object.bin",
            "tenant-a/./object.bin",
            "tenant-a/dir/",
        ] {
            paths.push(serde_json::from_value(serde_json::json!(raw)).unwrap());
        }

        for path in &paths {
            let put = store.put_if_absent(path.clone(), b"payload").unwrap_err();
            assert!(matches!(put, EhdbError::Storage(_)), "{path:?}: {put:?}");
            let get = store.get(path).unwrap_err();
            assert!(matches!(get, EhdbError::Storage(_)), "{path:?}: {get:?}");
        }
        let read_escape = store
            .get(&ObjectPath("../outside/secret.bin".to_string()))
            .unwrap_err();
        assert!(matches!(read_escape, EhdbError::Storage(_)));

        let mut outside_entries: Vec<_> = fs::read_dir(&outside)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        outside_entries.sort();
        assert_eq!(outside_entries, ["secret.bin"]);
        assert!(!root.exists(), "rejected paths must not create directories");
        let base_entries: Vec<_> = fs::read_dir(&base)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(base_entries, ["outside"]);

        fs::remove_dir_all(base).unwrap();
    }
}
