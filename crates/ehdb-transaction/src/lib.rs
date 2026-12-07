use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

use ehdb_core::{
    ChunkId, ConsumerName, DocumentId, EhdbError, EmbeddingModelId, NamespaceName, PrincipalId,
    Result, SnapshotId, StreamName, TableId, TableName, TableSchema, TenantId, TransactionId,
};
use ehdb_storage::{
    DataGravityShard, GeoLocation, ObjectDigest, ObjectPath, ObjectRef, ObjectReplica,
};
use ehdb_stream::{RetentionPolicy, Subject};
use ehdb_system::{
    EnvironmentName, ModuleDigest, ReleaseChannel, SystemCapability, SystemLibraryPath,
    SystemLibraryRevision, WasmTarget,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TransactionSequence(u64);

impl TransactionSequence {
    pub fn first() -> Self {
        Self(1)
    }

    /// The following sequence.
    ///
    /// # Panics
    ///
    /// When the sequence space is exhausted (`u64::MAX`). Code that appends
    /// should call [`Self::try_next`], which reports exhaustion as an error;
    /// before noetl/ehdb#426 this wrapped to `0` in release builds, an invalid
    /// transaction sequence.
    pub fn next(self) -> Self {
        self.try_next()
            .expect("transaction sequence space exhausted at u64::MAX")
    }

    /// The following sequence, or an error once `u64::MAX` has been used.
    pub fn try_next(self) -> Result<Self> {
        self.0.checked_add(1).map(Self).ok_or_else(|| {
            EhdbError::InvalidState("transaction sequence space exhausted at u64::MAX".to_string())
        })
    }

    pub fn value(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Mutation {
    Catalog(CatalogMutation),
    Stream(StreamMutation),
    Retrieval(RetrievalMutation),
    System(SystemMutation),
    Storage(StorageMutation),
}

/// Catalog mutations recorded in the transaction journal.
///
/// The enum is externally tagged (`{"DropTable": {...}}`), so variants are
/// persisted by name. Journal compatibility rules:
///
/// - Only append new variants; never rename, remove or reshape an existing
///   one, or journals already on disk stop replaying.
/// - Adding a variant is forward-compatible only: a newer binary replays any
///   older journal, but an older binary cannot open a journal that contains a
///   variant it does not know. `DropTable` and `RevokeScan` were added after
///   `CreateTable`/`CommitSnapshot`/`GrantScan`; once either is written, the
///   store can no longer be downgraded to a binary that predates them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum CatalogMutation {
    CreateTable {
        table_id: TableId,
        table_name: TableName,
        schema: TableSchema,
    },
    CommitSnapshot {
        table_id: TableId,
        snapshot_id: SnapshotId,
        parent_snapshot: Option<SnapshotId>,
        files: Vec<ObjectRef>,
    },
    GrantScan {
        table_id: TableId,
        principal: PrincipalId,
    },
    /// Not readable by binaries that predate it (no downgrade once written).
    DropTable { table_id: TableId },
    /// Not readable by binaries that predate it (no downgrade once written).
    RevokeScan {
        table_id: TableId,
        principal: PrincipalId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum StreamMutation {
    CreateStream {
        stream: StreamName,
        retention: RetentionPolicy,
    },
    CreateConsumer {
        stream: StreamName,
        consumer: ConsumerName,
    },
    Publish {
        stream: StreamName,
        subject: Subject,
        payload: Vec<u8>,
        sequence: u64,
    },
    Ack {
        stream: StreamName,
        consumer: ConsumerName,
        sequence: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum RetrievalMutation {
    RegisterDocument {
        document_id: DocumentId,
        source_uri: String,
        content_type: String,
    },
    RegisterChunk {
        document_id: DocumentId,
        chunk_id: ChunkId,
        ordinal: u32,
        text: String,
        checksum: String,
    },
    RegisterEmbedding {
        chunk_id: ChunkId,
        model_id: EmbeddingModelId,
        dimensions: usize,
        vector: Vec<f32>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum SystemMutation {
    PublishLibrary {
        path: SystemLibraryPath,
        revision: SystemLibraryRevision,
        digest: ModuleDigest,
        entry: String,
        target: WasmTarget,
        object_path: ObjectPath,
        byte_len: u64,
        capabilities: Vec<SystemCapability>,
    },
    BindLibrary {
        path: SystemLibraryPath,
        environment: EnvironmentName,
        channel: ReleaseChannel,
        revision: SystemLibraryRevision,
        digest: ModuleDigest,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum StorageMutation {
    RegisterReplica { replica: ObjectReplica },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransactionRecord {
    pub sequence: TransactionSequence,
    pub transaction_id: TransactionId,
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub mutations: Vec<Mutation>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitTransaction {
    pub transaction_id: TransactionId,
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub mutations: Vec<Mutation>,
}

#[derive(Debug, Default)]
pub struct InMemoryTransactionLog {
    next_sequence: Option<TransactionSequence>,
    records: BTreeMap<TransactionSequence, TransactionRecord>,
    transaction_ids: BTreeSet<TransactionId>,
}

impl InMemoryTransactionLog {
    pub fn append(&mut self, request: CommitTransaction) -> Result<TransactionRecord> {
        let record = self.build_record(request)?;
        self.insert_record(record.clone())?;
        Ok(record)
    }

    pub fn replay(&self, after: Option<TransactionSequence>) -> Vec<TransactionRecord> {
        self.records
            .iter()
            .filter(|(sequence, _)| after.is_none_or(|cursor| **sequence > cursor))
            .map(|(_, record)| record.clone())
            .collect()
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    fn build_record(&self, request: CommitTransaction) -> Result<TransactionRecord> {
        validate_transaction_id(&request.transaction_id)?;
        validate_tenant_namespace(&request.tenant, &request.namespace)?;
        validate_mutations(&request.mutations, false)?;
        if request.mutations.is_empty() {
            return Err(EhdbError::InvalidState(
                "transaction requires at least one mutation".to_string(),
            ));
        }
        if self.transaction_ids.contains(&request.transaction_id) {
            return Err(EhdbError::AlreadyExists(request.transaction_id.to_string()));
        }

        let sequence = self
            .next_sequence
            .unwrap_or_else(TransactionSequence::first);
        Ok(TransactionRecord {
            sequence,
            transaction_id: request.transaction_id,
            tenant: request.tenant,
            namespace: request.namespace,
            mutations: request.mutations,
        })
    }

    fn insert_record(&mut self, record: TransactionRecord) -> Result<()> {
        self.insert_record_inner(record, false)
    }

    fn insert_replayed_record(&mut self, record: TransactionRecord) -> Result<()> {
        self.insert_record_inner(record, true)
    }

    fn insert_record_inner(
        &mut self,
        record: TransactionRecord,
        allow_legacy_object_paths: bool,
    ) -> Result<()> {
        validate_transaction_record(&record, allow_legacy_object_paths)?;
        if record.mutations.is_empty() {
            return Err(EhdbError::InvalidState(
                "transaction requires at least one mutation".to_string(),
            ));
        }
        // Validate everything before mutating anything (noetl/ehdb#426): a
        // record refused for its sequence must not leave its id behind in
        // `transaction_ids`, or a corrected retry of the same transaction would
        // be refused as a duplicate.
        if self.transaction_ids.contains(&record.transaction_id) {
            return Err(EhdbError::AlreadyExists(record.transaction_id.to_string()));
        }

        let expected_sequence = self
            .next_sequence
            .unwrap_or_else(TransactionSequence::first);
        if record.sequence != expected_sequence {
            return Err(EhdbError::InvalidState(format!(
                "expected transaction sequence {}, got {}",
                expected_sequence.value(),
                record.sequence.value()
            )));
        }
        let next_sequence = record.sequence.try_next()?;

        self.transaction_ids.insert(record.transaction_id.clone());
        self.records.insert(record.sequence, record.clone());
        self.next_sequence = Some(next_sequence);
        Ok(())
    }
}

fn validate_transaction_record(
    record: &TransactionRecord,
    allow_legacy_object_paths: bool,
) -> Result<()> {
    validate_transaction_id(&record.transaction_id)?;
    validate_tenant_namespace(&record.tenant, &record.namespace)?;
    validate_mutations(&record.mutations, allow_legacy_object_paths)
}

fn validate_transaction_id(transaction_id: &TransactionId) -> Result<()> {
    TransactionId::new(transaction_id.as_str()).map(|_| ())
}

fn validate_tenant_namespace(tenant: &TenantId, namespace: &NamespaceName) -> Result<()> {
    TenantId::new(tenant.as_str()).map(|_| ())?;
    NamespaceName::new(namespace.as_str()).map(|_| ())
}

fn validate_mutations(mutations: &[Mutation], allow_legacy_object_paths: bool) -> Result<()> {
    for mutation in mutations {
        validate_mutation(mutation, allow_legacy_object_paths)?;
    }
    Ok(())
}

fn validate_mutation(mutation: &Mutation, allow_legacy_object_paths: bool) -> Result<()> {
    match mutation {
        Mutation::Catalog(mutation) => {
            validate_catalog_mutation(mutation, allow_legacy_object_paths)
        }
        Mutation::Stream(mutation) => validate_stream_mutation(mutation),
        Mutation::Retrieval(mutation) => validate_retrieval_mutation(mutation),
        Mutation::System(mutation) => validate_system_mutation(mutation, allow_legacy_object_paths),
        Mutation::Storage(mutation) => {
            validate_storage_mutation(mutation, allow_legacy_object_paths)
        }
    }
}

fn validate_catalog_mutation(
    mutation: &CatalogMutation,
    allow_legacy_object_paths: bool,
) -> Result<()> {
    match mutation {
        CatalogMutation::CreateTable {
            table_id,
            table_name,
            schema: _,
        } => {
            TableId::new(table_id.as_str()).map(|_| ())?;
            TableName::new(table_name.as_str()).map(|_| ())
        }
        CatalogMutation::CommitSnapshot {
            table_id,
            snapshot_id,
            parent_snapshot,
            files,
        } => {
            TableId::new(table_id.as_str()).map(|_| ())?;
            SnapshotId::new(snapshot_id.as_str()).map(|_| ())?;
            if let Some(parent_snapshot) = parent_snapshot {
                SnapshotId::new(parent_snapshot.as_str()).map(|_| ())?;
            }
            for file in files {
                validate_object_ref(file, allow_legacy_object_paths)?;
            }
            Ok(())
        }
        CatalogMutation::GrantScan {
            table_id,
            principal,
        }
        | CatalogMutation::RevokeScan {
            table_id,
            principal,
        } => {
            TableId::new(table_id.as_str()).map(|_| ())?;
            PrincipalId::new(principal.as_str()).map(|_| ())
        }
        CatalogMutation::DropTable { table_id } => TableId::new(table_id.as_str()).map(|_| ()),
    }
}

fn validate_stream_mutation(mutation: &StreamMutation) -> Result<()> {
    match mutation {
        StreamMutation::CreateStream {
            stream,
            retention: _,
        } => StreamName::new(stream.as_str()).map(|_| ()),
        StreamMutation::CreateConsumer { stream, consumer } => {
            StreamName::new(stream.as_str()).map(|_| ())?;
            ConsumerName::new(consumer.as_str()).map(|_| ())
        }
        StreamMutation::Publish {
            stream,
            subject,
            payload: _,
            sequence: _,
        } => {
            StreamName::new(stream.as_str()).map(|_| ())?;
            Subject::new(subject.as_str()).map(|_| ())
        }
        StreamMutation::Ack {
            stream,
            consumer,
            sequence: _,
        } => {
            StreamName::new(stream.as_str()).map(|_| ())?;
            ConsumerName::new(consumer.as_str()).map(|_| ())
        }
    }
}

fn validate_retrieval_mutation(mutation: &RetrievalMutation) -> Result<()> {
    match mutation {
        RetrievalMutation::RegisterDocument {
            document_id,
            source_uri: _,
            content_type: _,
        } => DocumentId::new(document_id.as_str()).map(|_| ()),
        RetrievalMutation::RegisterChunk {
            document_id,
            chunk_id,
            ordinal: _,
            text: _,
            checksum: _,
        } => {
            DocumentId::new(document_id.as_str()).map(|_| ())?;
            ChunkId::new(chunk_id.as_str()).map(|_| ())
        }
        RetrievalMutation::RegisterEmbedding {
            chunk_id,
            model_id,
            dimensions: _,
            vector: _,
        } => {
            ChunkId::new(chunk_id.as_str()).map(|_| ())?;
            EmbeddingModelId::new(model_id.as_str()).map(|_| ())
        }
    }
}

fn validate_system_mutation(
    mutation: &SystemMutation,
    allow_legacy_object_paths: bool,
) -> Result<()> {
    match mutation {
        SystemMutation::PublishLibrary {
            path,
            revision,
            digest,
            entry: _,
            target: _,
            object_path,
            byte_len: _,
            capabilities: _,
        } => {
            SystemLibraryPath::new(path.as_str()).map(|_| ())?;
            SystemLibraryRevision::new(revision.value()).map(|_| ())?;
            ModuleDigest::new(digest.as_str()).map(|_| ())?;
            validate_object_path(object_path, allow_legacy_object_paths)
        }
        SystemMutation::BindLibrary {
            path,
            environment,
            channel,
            revision,
            digest,
        } => {
            SystemLibraryPath::new(path.as_str()).map(|_| ())?;
            EnvironmentName::new(environment.as_str()).map(|_| ())?;
            ReleaseChannel::new(channel.as_str()).map(|_| ())?;
            SystemLibraryRevision::new(revision.value()).map(|_| ())?;
            ModuleDigest::new(digest.as_str()).map(|_| ())
        }
    }
}

fn validate_storage_mutation(
    mutation: &StorageMutation,
    allow_legacy_object_paths: bool,
) -> Result<()> {
    match mutation {
        StorageMutation::RegisterReplica { replica } => {
            validate_object_replica(replica, allow_legacy_object_paths)
        }
    }
}

fn validate_object_ref(object: &ObjectRef, allow_legacy_object_paths: bool) -> Result<()> {
    validate_object_path(&object.path, allow_legacy_object_paths)?;
    ObjectDigest::new(object.digest.as_str()).map(|_| ())?;
    validate_placement(&object.placement)
}

fn validate_object_replica(replica: &ObjectReplica, allow_legacy_object_paths: bool) -> Result<()> {
    validate_object_path(&replica.path, allow_legacy_object_paths)?;
    ObjectDigest::new(replica.digest.as_str()).map(|_| ())?;
    validate_placement(&replica.placement)
}

fn validate_object_path(path: &ObjectPath, allow_legacy_object_paths: bool) -> Result<()> {
    if allow_legacy_object_paths {
        path.validate_persisted()
    } else {
        ObjectPath::new(path.as_str()).map(|_| ())
    }
}

fn validate_placement(placement: &ehdb_storage::ObjectPlacement) -> Result<()> {
    GeoLocation::new(
        placement.geo.provider.clone(),
        placement.geo.region.as_str(),
        placement.geo.zone.as_deref(),
    )
    .map(|_| ())?;
    DataGravityShard::new(placement.data_gravity_shard.as_str()).map(|_| ())
}

#[derive(Debug)]
pub struct LocalJsonlTransactionLog {
    path: PathBuf,
    inner: InMemoryTransactionLog,
    /// Torn **tail** records skipped when this log was opened (noetl/ehdb#262).
    ///
    /// ⚠ Surfaced, not merely logged. A scan that returns 811 of 812 records
    /// reads exactly like a complete one unless the skip is visible from
    /// outside the process, and a skip that is not in the reply is strictly
    /// worse than failing — it turns a loud corruption signal into a quiet
    /// wrong answer. Callers must propagate this.
    torn_tail_skipped: usize,
    /// Applied before the first append; see `ehdb_core::journal::TailRepair`.
    repair: ehdb_core::journal::TailRepair,
}

impl LocalJsonlTransactionLog {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let mut inner = InMemoryTransactionLog::default();

        // noetl/ehdb#262 — a torn record is skipped ONLY when it is the tail,
        // and never silently; noetl/ehdb#426 — and it is cut off the file, so
        // the next append does not glue onto it. The rules, and why each one is
        // shaped the way it is, live on `ehdb_core::journal::read_jsonl`, shared
        // with the stream log and the system library catalog.
        //
        // ⚠ The skip is safe here and only here: `append_record_to_disk` is
        // `to_writer` -> `write_all(b"\n")` -> `sync_data()`, so a partial FINAL
        // line is one whose `sync_data` never completed and that no writer was
        // told was durable. On prod 2026-08-12 failing on it made every
        // execution unreadable because of one torn record at line 45 of 46.
        let read = ehdb_core::journal::read_jsonl::<TransactionRecord>(
            &path,
            map_transaction_log_decode_error,
        )?;
        // Counted on the struct rather than logged: this crate has no tracing
        // dependency; the caller has a logger and a reply to put it in.
        let torn_tail_skipped = read.torn_tail_skipped;
        let repair = read.repair;
        for (_, record) in read.entries {
            inner.insert_replayed_record(record)?;
        }

        Ok(Self {
            path,
            inner,
            torn_tail_skipped,
            repair,
        })
    }

    /// Torn tail records skipped at open — see [`Self::torn_tail_skipped`].
    /// `0` on a clean log, which is the overwhelmingly common case.
    pub fn torn_tail_skipped(&self) -> usize {
        self.torn_tail_skipped
    }

    pub fn append(&mut self, request: CommitTransaction) -> Result<TransactionRecord> {
        let record = self.inner.build_record(request)?;
        // `insert_record` also checks this, but the durable path must reject an
        // exhausted sequence before the journal is changed.
        record.sequence.try_next()?;
        self.append_record_to_disk(&record)?;
        self.inner.insert_record(record.clone())?;
        Ok(record)
    }

    /// Append N records with ONE file open and ONE `fsync` (noetl/ai-meta#155).
    ///
    /// [`Self::append`] pays an open + write + `sync_data` per record. Measured
    /// at production scale (33 KB records) that is ~118 ms **on an empty
    /// store** — essentially fixed per record, and the dominant cost of
    /// mirroring into the EHDB event-log tier, which appends one record per
    /// event.
    ///
    /// Durability is unchanged: this returns only after the single `sync_data`
    /// covering every record in the batch, so a returned record is on disk
    /// exactly as it was before. Ordering is unchanged: records are built and
    /// written in request order.
    ///
    /// Atomicity is NOT stronger than the per-record path and deliberately so —
    /// a torn write mid-batch leaves the prefix durable, the same state a crash
    /// between two single appends leaves. The log is replay-truth, so a partial
    /// batch replays as a shorter log rather than a corrupt one.
    ///
    /// On error nothing is inserted into the in-memory index, so the index
    /// never claims a record the file does not hold.
    pub fn append_batch(
        &mut self,
        requests: Vec<CommitTransaction>,
    ) -> Result<Vec<TransactionRecord>> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        // Build every record before writing a byte, so a malformed request in
        // the batch fails with nothing on disk.
        //
        // `build_record` takes `&self` and reads `next_sequence` WITHOUT
        // advancing it, so it hands every record in the batch the same sequence
        // and cannot see ids used earlier in this same batch. Both gaps are
        // closed here rather than by inserting as we go, because inserting
        // before the write would leave the in-memory index holding records the
        // file does not — the direction that turns a failed write into a lie.
        let mut records: Vec<TransactionRecord> = Vec::with_capacity(requests.len());
        let mut batch_ids: BTreeSet<TransactionId> = BTreeSet::new();
        for request in requests {
            let mut record = self.inner.build_record(request)?;
            if !batch_ids.insert(record.transaction_id.clone()) {
                return Err(EhdbError::AlreadyExists(record.transaction_id.to_string()));
            }
            if let Some(previous) = records.last() {
                record.sequence = previous.sequence.try_next()?;
            }
            records.push(record);
        }

        // Sequence exhaustion is an input error, not a write failure. Check
        // every record, especially the batch tail whose successor is otherwise
        // never computed while stamping the batch, before touching the file.
        for record in &records {
            record.sequence.try_next()?;
        }

        // Disk first, then the index — the same order the single-record path
        // uses, so a write failure leaves the index behind the file rather than
        // ahead of it. `insert_record` re-validates sequence continuity, so a
        // mis-stamped batch fails loudly instead of landing out of order.
        self.append_records_to_disk(&records)?;
        for record in &records {
            self.inner.insert_record(record.clone())?;
        }
        Ok(records)
    }

    pub fn preview_record(&self, request: CommitTransaction) -> Result<TransactionRecord> {
        self.inner.build_record(request)
    }

    pub fn replay(&self, after: Option<TransactionSequence>) -> Vec<TransactionRecord> {
        self.inner.replay(after)
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// One open, N writes, ONE `sync_data`. The single-record path is this with
    /// a batch of one, kept separate only so the hot single-append path does not
    /// allocate a slice.
    fn append_records_to_disk(&mut self, records: &[TransactionRecord]) -> Result<()> {
        // Repair a torn tail left by a crash BEFORE appending, never at
        // open: open is also a read path (noetl/ehdb#426).
        self.repair.apply(&self.path)?;
        if records.is_empty() {
            return Ok(());
        }
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).map_err(|err| EhdbError::Storage(err.to_string()))?;
        }

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .map_err(|err| EhdbError::Storage(err.to_string()))?;
        // Serialise into one buffer so the batch reaches the file as a single
        // `write_all` — N small writes to an O_APPEND fd are N syscalls, and
        // interleaving is what a torn batch would look like on replay.
        let mut buf = Vec::new();
        for record in records {
            serde_json::to_writer(&mut buf, record)
                .map_err(|err| EhdbError::Storage(err.to_string()))?;
            buf.push(b'\n');
        }
        file.write_all(&buf)
            .map_err(|err| EhdbError::Storage(err.to_string()))?;
        file.sync_data()
            .map_err(|err| EhdbError::Storage(err.to_string()))?;
        Ok(())
    }

    fn append_record_to_disk(&mut self, record: &TransactionRecord) -> Result<()> {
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
        serde_json::to_writer(&mut file, record)
            .map_err(|err| EhdbError::Storage(err.to_string()))?;
        file.write_all(b"\n")
            .map_err(|err| EhdbError::Storage(err.to_string()))?;
        file.sync_data()
            .map_err(|err| EhdbError::Storage(err.to_string()))?;
        Ok(())
    }
}

fn map_transaction_log_decode_error(line: usize, err: serde_json::Error) -> EhdbError {
    let message = err.to_string();
    if let Some(value) = message.strip_prefix("invalid identifier: ") {
        let value = value
            .rsplit_once(" at line ")
            .map_or(value, |(identifier, _)| identifier);
        EhdbError::InvalidIdentifier(value.to_string())
    } else {
        EhdbError::Storage(format!(
            "invalid transaction log record at line {line}: {err}"
        ))
    }
}

#[cfg(test)]
mod torn_record_tests {
    use super::*;
    use std::io::Write;

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "ehdb-torn-{tag}-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&d).unwrap();
        d.join("log.jsonl")
    }

    fn commit(id: &str) -> CommitTransaction {
        super::tests::stream_transaction(
            id,
            TenantId::new("tenant-a").unwrap(),
            NamespaceName::new("system").unwrap(),
            "events",
            1_000,
        )
    }

    fn append_n(path: &Path, n: usize) {
        let mut log = LocalJsonlTransactionLog::open(path.to_path_buf()).unwrap();
        for i in 0..n {
            let tx = super::tests::stream_transaction(
                &format!("tx-{i}"),
                TenantId::new("tenant-a").unwrap(),
                NamespaceName::new("system").unwrap(),
                "events",
                i as u64 + 1,
            );
            log.append(tx).unwrap();
        }
    }

    /// ⭐ A torn TAIL is skipped, counted, and the rest of the log is readable.
    ///
    /// ⚠ THE PROD INCIDENT THIS CLOSES. On 2026-08-12 one torn record at line 45
    /// of 46 made **every** execution unreadable: the comparator answered
    /// `ehdb_unavailable` for all 12 executions in the batch, 11 of which were
    /// perfectly intact.
    ///
    /// Skipping is safe here and only here: `append_record_to_disk` is
    /// `to_writer` -> `write_all(b"\n")` -> `sync_data()`, so a partial FINAL
    /// line is one whose `sync_data` never completed. Nothing was ever told it
    /// was durable.
    #[test]
    fn a_torn_tail_is_skipped_counted_and_the_rest_still_reads() {
        let p = tmp("tail");
        append_n(&p, 3);
        // Simulate the crash: a partial JSON object, no trailing newline.
        let mut f = fs::OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(b"{\"transaction_id\":\"tx-torn\",\"ten")
            .unwrap();
        drop(f);

        let log = LocalJsonlTransactionLog::open(p).expect("a torn TAIL must not fail the open");
        assert_eq!(
            log.torn_tail_skipped(),
            1,
            "the skip must be COUNTED — a scan that silently returns n-1 records \
             reads exactly like a complete one"
        );
    }

    /// noetl/ehdb#426: opening is a read. A sealed segment is opened by read
    /// paths that never append, and each of them must still see — and report —
    /// its torn tail. The first fix repaired the file during open, so only the
    /// first reader ever saw the tear.
    #[test]
    fn opening_without_appending_leaves_the_tear_visible_and_the_file_untouched() {
        let p = tmp("ro-open");
        append_n(&p, 2);
        let mut f = fs::OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(b"{\"transaction_id\":\"tx-torn\",\"ten")
            .unwrap();
        drop(f);
        let before = fs::read(&p).unwrap();
        for _ in 0..3 {
            let log = LocalJsonlTransactionLog::open(p.clone()).unwrap();
            assert_eq!(
                log.torn_tail_skipped(),
                1,
                "a reader lost the torn-tail signal"
            );
            assert_eq!(log.len(), 2);
        }
        assert_eq!(
            fs::read(&p).unwrap(),
            before,
            "opening the log changed the file"
        );
    }

    /// noetl/ehdb#426: one crash plus one append used to make the log
    /// unopenable. The torn tail was skipped at open but left on disk, the next
    /// append was glued onto it, and the reopen saw a torn MIDDLE.
    #[test]
    fn an_append_after_a_torn_tail_still_reopens() {
        let p = tmp("tail-then-append");
        append_n(&p, 3);
        let mut f = fs::OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(b"{\"transaction_id\":\"tx-torn\",\"ten")
            .unwrap();
        drop(f);

        let mut log = LocalJsonlTransactionLog::open(p.clone()).unwrap();
        assert_eq!(log.torn_tail_skipped(), 1);
        log.append(commit("tx-after")).unwrap();
        drop(log);

        let log = LocalJsonlTransactionLog::open(p).expect("one crash + one append must reopen");
        assert_eq!(
            log.torn_tail_skipped(),
            0,
            "the torn bytes must be gone from disk"
        );
        assert_eq!(log.len(), 4);
    }

    /// A complete final record that lost only its newline is kept, and the next
    /// append does not land on the same line.
    #[test]
    fn a_final_record_missing_its_newline_is_kept_and_appendable() {
        let p = tmp("no-newline");
        append_n(&p, 2);
        let mut bytes = fs::read(&p).unwrap();
        assert_eq!(bytes.pop(), Some(b'\n'));
        fs::write(&p, &bytes).unwrap();

        let mut log = LocalJsonlTransactionLog::open(p.clone()).unwrap();
        assert_eq!(log.len(), 2);
        log.append(commit("tx-after")).unwrap();
        drop(log);

        let log = LocalJsonlTransactionLog::open(p).expect("must reopen");
        assert_eq!(log.len(), 3);
        assert_eq!(log.torn_tail_skipped(), 0);
    }

    /// A crash can tear a multi-byte UTF-8 character. That is a truncated
    /// record like any other, not an invalid-text error that fails the open.
    #[test]
    fn a_tail_torn_inside_a_utf8_character_is_a_torn_tail() {
        let p = tmp("utf8");
        append_n(&p, 1);
        let mut f = fs::OpenOptions::new().append(true).open(&p).unwrap();
        // First byte of the 3-byte encoding of U+20AC.
        f.write_all(b"{\"transaction_id\":\"tx-\xE2").unwrap();
        drop(f);
        let log = LocalJsonlTransactionLog::open(p).expect("torn UTF-8 at the tail must open");
        assert_eq!(log.torn_tail_skipped(), 1);
        assert_eq!(log.len(), 1);
    }

    /// A torn record with well-formed records AFTER it still fails the open.
    ///
    /// That record WAS acknowledged and is now unreadable, so serving the log
    /// without it would be serving an edited history. This is the half of the
    /// old posture that was right.
    #[test]
    fn a_torn_middle_still_fails_the_whole_open() {
        let p = tmp("middle");
        append_n(&p, 2);
        let existing = fs::read_to_string(&p).unwrap();
        let mut lines: Vec<&str> = existing.lines().collect();
        assert!(lines.len() >= 2, "fixture needs at least two records");
        // Corrupt the FIRST record, leaving a well-formed one after it.
        let corrupted = format!(
            "{{\"transaction_id\":\"tx-broken\",\"ten\n{}\n",
            lines.pop().unwrap()
        );
        fs::write(&p, corrupted).unwrap();

        let err = LocalJsonlTransactionLog::open(p)
            .expect_err("a torn record with records after it must still fail");
        let msg = format!("{err:?}");
        assert!(
            msg.contains("invalid transaction log record"),
            "the failure must name the torn record: {msg}"
        );
    }

    /// ⭐ A COMPLETE record that fails validation is never skipped — not even
    /// at the tail.
    ///
    /// ⚠ This is the narrowing the existing suite forced. The first cut of this
    /// change skipped any tail that failed to deserialize, which broke five
    /// tests whose fixtures are single complete-but-invalid records
    /// (`..._rejects_invalid_record_identifiers_on_open` and friends). They were
    /// right: an unknown field or a bad identifier is a well-formed record with
    /// bad content — corruption or a version skew — not an interrupted append.
    /// Only a TRUNCATED record (`serde_json::Error::is_eof`) can be the torn
    /// tail this skip exists for.
    #[test]
    fn a_complete_but_invalid_tail_record_still_fails() {
        let p = tmp("invalid-tail");
        append_n(&p, 2);
        let mut f = fs::OpenOptions::new().append(true).open(&p).unwrap();
        // Complete JSON, terminated, with a field the record type refuses.
        f.write_all(b"{\"not_a_transaction_record\": true}\n")
            .unwrap();
        drop(f);
        assert!(
            LocalJsonlTransactionLog::open(p).is_err(),
            "a COMPLETE record that fails validation must not be mistaken for a \
             torn tail — it was written successfully, so discarding it would \
             drop a record someone wrote"
        );
    }

    /// The counter is a measurement, not a constant.
    #[test]
    fn a_clean_log_reports_no_skips() {
        let p = tmp("clean");
        append_n(&p, 3);
        let log = LocalJsonlTransactionLog::open(p).unwrap();
        assert_eq!(log.torn_tail_skipped(), 0);
    }

    /// Trailing blank lines after a torn record do not make it look like a tail
    /// with records after it, nor a middle. The "is anything real after this?"
    /// question is about NON-EMPTY lines.
    #[test]
    fn blank_lines_after_a_torn_tail_do_not_change_the_verdict() {
        let p = tmp("blanks");
        append_n(&p, 2);
        let mut f = fs::OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(b"{\"transaction_id\":\"tx-torn\",\"ten\n\n\n")
            .unwrap();
        drop(f);
        let log = LocalJsonlTransactionLog::open(p)
            .expect("blank lines after a torn tail must not turn it into a middle");
        assert_eq!(log.torn_tail_skipped(), 1);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };

    use ehdb_core::{ColumnSchema, DataType};
    use ehdb_storage::{ObjectDigest, ObjectPath, ObjectPlacement, ObjectReplica};
    use ehdb_system::{SystemCapability, WasmTarget};

    use super::*;

    #[test]
    fn transaction_sequence_refuses_to_wrap() {
        let last: TransactionSequence = serde_json::from_str("18446744073709551615").unwrap();
        assert!(matches!(last.try_next(), Err(EhdbError::InvalidState(_))));
        assert_eq!(TransactionSequence::first().try_next().unwrap().value(), 2);
    }

    #[test]
    fn a_sequence_refusal_does_not_consume_the_transaction_id() {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();
        let mut record = log
            .build_record(stream_transaction(
                "tx-retry",
                tenant.clone(),
                namespace.clone(),
                "events",
                1,
            ))
            .unwrap();
        let good_sequence = record.sequence;
        record.sequence = good_sequence.next();
        assert!(matches!(
            log.insert_record(record.clone()),
            Err(EhdbError::InvalidState(_))
        ));
        assert!(log.is_empty());

        record.sequence = good_sequence;
        log.insert_record(record).unwrap();
        assert_eq!(log.len(), 1);
    }

    fn ids() -> (TenantId, NamespaceName) {
        (
            TenantId::new("tenant-a").unwrap(),
            NamespaceName::new("system").unwrap(),
        )
    }

    pub(super) fn stream_transaction(
        transaction_id: &str,
        tenant: TenantId,
        namespace: NamespaceName,
        stream: &str,
        sequence: u64,
    ) -> CommitTransaction {
        CommitTransaction {
            transaction_id: TransactionId::new(transaction_id).unwrap(),
            tenant,
            namespace,
            mutations: vec![Mutation::Stream(StreamMutation::Publish {
                stream: StreamName::new(stream).unwrap(),
                subject: Subject::new("noetl.event").unwrap(),
                payload: format!("event-{sequence}").into_bytes(),
                sequence,
            })],
        }
    }

    fn schema() -> TableSchema {
        TableSchema::new(vec![ColumnSchema::new(
            "execution_id",
            DataType::Utf8,
            false,
        )
        .unwrap()])
        .unwrap()
    }

    fn temp_log_path(test_name: &str) -> PathBuf {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "ehdb-transaction-{test_name}-{}-{suffix}.jsonl",
            std::process::id()
        ))
    }

    fn digest(suffix: char) -> ModuleDigest {
        ModuleDigest::new(format!("sha256:{}{}", "b".repeat(63), suffix)).unwrap()
    }

    fn write_raw_records(path: &Path, records: &[serde_json::Value]) {
        let text = records
            .iter()
            .map(serde_json::Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(path, format!("{text}\n")).unwrap();
    }

    fn stream_record_json() -> serde_json::Value {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();
        let record = log
            .append(stream_transaction(
                "txn-0001",
                tenant,
                namespace,
                "execution-events",
                1,
            ))
            .unwrap();
        serde_json::to_value(record).unwrap()
    }

    fn catalog_record_json() -> serde_json::Value {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();
        let record = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-catalog-0001").unwrap(),
                tenant,
                namespace,
                mutations: vec![Mutation::Catalog(CatalogMutation::CreateTable {
                    table_id: TableId::new("tenant-a_system_executions").unwrap(),
                    table_name: TableName::new("executions").unwrap(),
                    schema: schema(),
                })],
            })
            .unwrap();
        serde_json::to_value(record).unwrap()
    }

    fn retrieval_record_json() -> serde_json::Value {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();
        let record = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-retrieval-0001").unwrap(),
                tenant,
                namespace,
                mutations: vec![Mutation::Retrieval(RetrievalMutation::RegisterChunk {
                    document_id: DocumentId::new("doc-0001").unwrap(),
                    chunk_id: ChunkId::new("chunk-0001").unwrap(),
                    ordinal: 0,
                    text: "NoETL retrieval context".to_string(),
                    checksum: "sha256:test".to_string(),
                })],
            })
            .unwrap();
        serde_json::to_value(record).unwrap()
    }

    fn system_record_json() -> serde_json::Value {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();
        let record = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-system-0001").unwrap(),
                tenant,
                namespace,
                mutations: vec![Mutation::System(SystemMutation::PublishLibrary {
                    path: SystemLibraryPath::new("system/catalog/bootstrap").unwrap(),
                    revision: SystemLibraryRevision::new(1).unwrap(),
                    digest: digest('1'),
                    entry: "run".to_string(),
                    target: WasmTarget::Wasm32UnknownUnknown,
                    object_path: ObjectPath::new(
                        "system-libraries/system/catalog/bootstrap/1/module.wasm",
                    )
                    .unwrap(),
                    byte_len: 512,
                    capabilities: vec![SystemCapability::EhdbCatalogWrite],
                })],
            })
            .unwrap();
        serde_json::to_value(record).unwrap()
    }

    fn storage_record_json() -> serde_json::Value {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();
        let record = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-storage-0001").unwrap(),
                tenant,
                namespace,
                mutations: vec![Mutation::Storage(StorageMutation::RegisterReplica {
                    replica: ObjectReplica {
                        path: ObjectPath::new("tenant-a/system/table/part-000.arrow").unwrap(),
                        len: 4096,
                        digest: ObjectDigest::new(format!("sha256:{}", "a".repeat(64))).unwrap(),
                        placement: ObjectPlacement::local_dev(),
                    },
                })],
            })
            .unwrap();
        serde_json::to_value(record).unwrap()
    }

    #[test]
    fn appends_and_replays_transactions_in_order() {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();

        let first = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-0001").unwrap(),
                tenant: tenant.clone(),
                namespace: namespace.clone(),
                mutations: vec![Mutation::Stream(StreamMutation::CreateStream {
                    stream: StreamName::new("execution-events").unwrap(),
                    retention: RetentionPolicy::KeepAll,
                })],
            })
            .unwrap();
        let second = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-0002").unwrap(),
                tenant,
                namespace,
                mutations: vec![Mutation::Stream(StreamMutation::Publish {
                    stream: StreamName::new("execution-events").unwrap(),
                    subject: Subject::new("noetl.event").unwrap(),
                    payload: b"event-1".to_vec(),
                    sequence: 1,
                })],
            })
            .unwrap();

        assert_eq!(first.sequence.value(), 1);
        assert_eq!(second.sequence.value(), 2);
        assert_eq!(log.replay(Some(first.sequence)), vec![second]);
    }

    #[test]
    fn rejects_duplicate_transaction_id() {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();

        let request = CommitTransaction {
            transaction_id: TransactionId::new("txn-0001").unwrap(),
            tenant,
            namespace,
            mutations: vec![Mutation::Catalog(CatalogMutation::CreateTable {
                table_id: TableId::new("tenant-a_system_executions").unwrap(),
                table_name: TableName::new("executions").unwrap(),
                schema: schema(),
            })],
        };

        log.append(request.clone()).unwrap();
        let error = log.append(request).unwrap_err();

        assert!(matches!(error, EhdbError::AlreadyExists(_)));
    }

    #[test]
    fn rejects_empty_transaction() {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();

        let error = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-0001").unwrap(),
                tenant,
                namespace,
                mutations: vec![],
            })
            .unwrap_err();

        assert!(matches!(error, EhdbError::InvalidState(_)));
    }

    #[test]
    fn records_system_library_publish_and_binding_mutations() {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();
        let path = SystemLibraryPath::new("system/catalog/bootstrap").unwrap();
        let revision = SystemLibraryRevision::new(1).unwrap();
        let digest = digest('1');

        let record = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-0001").unwrap(),
                tenant,
                namespace,
                mutations: vec![
                    Mutation::System(SystemMutation::PublishLibrary {
                        path: path.clone(),
                        revision,
                        digest: digest.clone(),
                        entry: "run".to_string(),
                        target: WasmTarget::Wasm32UnknownUnknown,
                        object_path: ObjectPath::new(
                            "system-libraries/system/catalog/bootstrap/1/module.wasm",
                        )
                        .unwrap(),
                        byte_len: 512,
                        capabilities: vec![SystemCapability::EhdbCatalogWrite],
                    }),
                    Mutation::System(SystemMutation::BindLibrary {
                        path,
                        environment: EnvironmentName::new("kind").unwrap(),
                        channel: ReleaseChannel::stable(),
                        revision,
                        digest,
                    }),
                ],
            })
            .unwrap();

        assert_eq!(log.replay(None), vec![record]);
    }

    #[test]
    fn records_storage_replica_registration_mutation() {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();
        let replica = ObjectReplica {
            path: ObjectPath::new("tenant-a/system/table/part-000.arrow").unwrap(),
            len: 4096,
            digest: ObjectDigest::new(format!("sha256:{}", "a".repeat(64))).unwrap(),
            placement: ObjectPlacement::local_dev(),
        };

        let record = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-storage-0001").unwrap(),
                tenant,
                namespace,
                mutations: vec![Mutation::Storage(StorageMutation::RegisterReplica {
                    replica,
                })],
            })
            .unwrap();

        assert_eq!(log.replay(None), vec![record]);
    }

    #[test]
    fn records_catalog_scan_grant_mutation() {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();

        let record = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-grant-scan-0001").unwrap(),
                tenant,
                namespace,
                mutations: vec![Mutation::Catalog(CatalogMutation::GrantScan {
                    table_id: TableId::new("tenant-a_system_executions").unwrap(),
                    principal: PrincipalId::new("worker-system").unwrap(),
                })],
            })
            .unwrap();

        assert_eq!(log.replay(None), vec![record]);
    }

    #[test]
    fn records_catalog_drop_and_scan_revoke_mutations() {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();

        let record = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-catalog-remove-0001").unwrap(),
                tenant,
                namespace,
                mutations: vec![
                    Mutation::Catalog(CatalogMutation::RevokeScan {
                        table_id: TableId::new("tenant-a_system_executions").unwrap(),
                        principal: PrincipalId::new("worker-system").unwrap(),
                    }),
                    Mutation::Catalog(CatalogMutation::DropTable {
                        table_id: TableId::new("tenant-a_system_executions").unwrap(),
                    }),
                ],
            })
            .unwrap();

        assert_eq!(log.replay(None), vec![record]);
    }

    #[test]
    fn catalog_mutation_additions_preserve_legacy_json_shape() {
        let legacy = serde_json::json!({
            "sequence": 1,
            "transaction_id": "txn-grant-scan-0001",
            "tenant": "tenant-a",
            "namespace": "system",
            "mutations": [{
                "Catalog": {
                    "GrantScan": {
                        "table_id": "tenant-a_system_executions",
                        "principal": "worker-system"
                    }
                }
            }]
        });

        let record: TransactionRecord = serde_json::from_value(legacy.clone()).unwrap();

        assert_eq!(serde_json::to_value(record).unwrap(), legacy);
    }

    #[test]
    fn replay_after_latest_sequence_returns_empty() {
        let (tenant, namespace) = ids();
        let mut log = InMemoryTransactionLog::default();
        let record = log
            .append(CommitTransaction {
                transaction_id: TransactionId::new("txn-0001").unwrap(),
                tenant,
                namespace,
                mutations: vec![Mutation::Stream(StreamMutation::CreateStream {
                    stream: StreamName::new("execution-events").unwrap(),
                    retention: RetentionPolicy::KeepAll,
                })],
            })
            .unwrap();

        assert!(log.replay(Some(record.sequence)).is_empty());
    }

    #[test]
    fn local_jsonl_log_persists_and_replays_after_reopen() {
        let path = temp_log_path("restart");
        let (tenant, namespace) = ids();

        let mut log = LocalJsonlTransactionLog::open(&path).unwrap();
        let first = log
            .append(stream_transaction(
                "txn-0001",
                tenant.clone(),
                namespace.clone(),
                "execution-events",
                1,
            ))
            .unwrap();
        let second = log
            .append(stream_transaction(
                "txn-0002",
                tenant.clone(),
                namespace.clone(),
                "execution-events",
                2,
            ))
            .unwrap();
        assert_eq!(log.len(), 2);
        drop(log);

        let mut reopened = LocalJsonlTransactionLog::open(&path).unwrap();
        assert_eq!(reopened.replay(None), vec![first, second.clone()]);
        assert_eq!(reopened.path(), path.as_path());

        let third = reopened
            .append(stream_transaction(
                "txn-0003",
                tenant,
                namespace,
                "execution-events",
                3,
            ))
            .unwrap();
        assert_eq!(third.sequence.value(), 3);
        assert_eq!(reopened.replay(Some(second.sequence)), vec![third]);

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_replays_legacy_object_paths() {
        let path = temp_log_path("legacy-object-path");
        let mut record = storage_record_json();
        record["mutations"][0]["Storage"]["RegisterReplica"]["replica"]["path"] =
            serde_json::json!("tenant-a/system/table/");
        write_raw_records(&path, &[record]);

        let reopened = LocalJsonlTransactionLog::open(&path).unwrap();

        assert_eq!(reopened.len(), 1);

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_append_rejects_exhaustion_without_changing_the_journal() {
        let path = temp_log_path("sequence-exhaustion");
        let (tenant, namespace) = ids();
        let mut log = LocalJsonlTransactionLog::open(&path).unwrap();
        let persisted = log
            .append(stream_transaction(
                "txn-persisted",
                tenant.clone(),
                namespace.clone(),
                "execution-events",
                1,
            ))
            .unwrap();
        let journal_before = fs::read(&path).unwrap();
        log.inner.next_sequence = Some(TransactionSequence(u64::MAX));

        let error = log
            .append(stream_transaction(
                "txn-exhausted",
                tenant,
                namespace,
                "execution-events",
                2,
            ))
            .unwrap_err();

        assert!(matches!(error, EhdbError::InvalidState(_)));
        assert_eq!(fs::read(&path).unwrap(), journal_before);
        drop(log);

        let reopened = LocalJsonlTransactionLog::open(&path).unwrap();
        assert_eq!(reopened.replay(None), vec![persisted]);

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_duplicate_transaction_after_reopen() {
        let path = temp_log_path("duplicate");
        let (tenant, namespace) = ids();

        let mut log = LocalJsonlTransactionLog::open(&path).unwrap();
        log.append(stream_transaction(
            "txn-0001",
            tenant.clone(),
            namespace.clone(),
            "execution-events",
            1,
        ))
        .unwrap();
        drop(log);

        let mut reopened = LocalJsonlTransactionLog::open(&path).unwrap();
        let error = reopened
            .append(stream_transaction(
                "txn-0001",
                tenant,
                namespace,
                "execution-events",
                2,
            ))
            .unwrap_err();

        assert!(matches!(error, EhdbError::AlreadyExists(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_invalid_record_identifiers_on_open() {
        let path = temp_log_path("invalid-record-identifiers");
        let mut record = stream_record_json();
        record["transaction_id"] = serde_json::json!("txn bad");

        write_raw_records(&path, &[record]);

        let error = LocalJsonlTransactionLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_unknown_transaction_fields_on_open() {
        for (case, mut record, pointer) in [
            ("record", stream_record_json(), ""),
            (
                "catalog",
                catalog_record_json(),
                "/mutations/0/Catalog/CreateTable",
            ),
            (
                "stream",
                stream_record_json(),
                "/mutations/0/Stream/Publish",
            ),
            (
                "retrieval",
                retrieval_record_json(),
                "/mutations/0/Retrieval/RegisterChunk",
            ),
            (
                "system",
                system_record_json(),
                "/mutations/0/System/PublishLibrary",
            ),
            (
                "storage",
                storage_record_json(),
                "/mutations/0/Storage/RegisterReplica",
            ),
        ] {
            let path = temp_log_path(&format!("unknown-transaction-field-{case}"));
            let target = if pointer.is_empty() {
                &mut record
            } else {
                record.pointer_mut(pointer).unwrap()
            };
            target
                .as_object_mut()
                .unwrap()
                .insert("unexpected".to_string(), serde_json::json!("field"));
            write_raw_records(&path, &[record]);

            assert!(matches!(
                LocalJsonlTransactionLog::open(&path).unwrap_err(),
                EhdbError::Storage(_)
            ));

            fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn local_jsonl_log_rejects_invalid_catalog_mutation_identifiers_on_open() {
        let path = temp_log_path("invalid-catalog-mutation-identifiers");
        let mut record = catalog_record_json();
        *record
            .pointer_mut("/mutations/0/Catalog/CreateTable/table_id")
            .unwrap() = serde_json::json!("bad table");

        write_raw_records(&path, &[record]);

        let error = LocalJsonlTransactionLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_invalid_stream_mutation_identifiers_on_open() {
        let path = temp_log_path("invalid-stream-mutation-identifiers");
        let mut record = stream_record_json();
        *record
            .pointer_mut("/mutations/0/Stream/Publish/subject")
            .unwrap() = serde_json::json!("noetl.*");

        write_raw_records(&path, &[record]);

        let error = LocalJsonlTransactionLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_invalid_retrieval_mutation_identifiers_on_open() {
        let path = temp_log_path("invalid-retrieval-mutation-identifiers");
        let mut record = retrieval_record_json();
        *record
            .pointer_mut("/mutations/0/Retrieval/RegisterChunk/chunk_id")
            .unwrap() = serde_json::json!("bad chunk");

        write_raw_records(&path, &[record]);

        let error = LocalJsonlTransactionLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_invalid_system_mutation_identifiers_on_open() {
        let path = temp_log_path("invalid-system-mutation-identifiers");
        let mut record = system_record_json();
        *record
            .pointer_mut("/mutations/0/System/PublishLibrary/digest")
            .unwrap() = serde_json::json!("sha256:not-a-valid-digest");

        write_raw_records(&path, &[record]);

        let error = LocalJsonlTransactionLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_invalid_storage_mutation_identifiers_on_open() {
        let path = temp_log_path("invalid-storage-mutation-identifiers");
        let mut record = storage_record_json();
        *record
            .pointer_mut("/mutations/0/Storage/RegisterReplica/replica/path")
            .unwrap() = serde_json::json!("../unsafe");

        write_raw_records(&path, &[record]);

        let error = LocalJsonlTransactionLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::Storage(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_corrupt_records_on_open() {
        let path = temp_log_path("corrupt");
        fs::write(&path, b"not-json\n").unwrap();

        let error = LocalJsonlTransactionLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::Storage(_)));

        fs::remove_file(path).unwrap();
    }
}

#[cfg(test)]
mod append_batch_tests {
    use super::*;

    fn tmp(tag: &str) -> PathBuf {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("ehdb-batch-{tag}-{}-{n}.jsonl", std::process::id()))
    }

    fn req(id: &str) -> CommitTransaction {
        CommitTransaction {
            transaction_id: TransactionId::new(id.to_string()).unwrap(),
            tenant: TenantId::new("t".to_string()).unwrap(),
            namespace: NamespaceName::new("n".to_string()).unwrap(),
            mutations: vec![Mutation::Stream(StreamMutation::CreateStream {
                stream: StreamName::new(format!("s-{id}")).unwrap(),
                retention: RetentionPolicy::KeepAll,
            })],
        }
    }

    /// A batch must be indistinguishable from the same records appended one at
    /// a time (noetl/ai-meta#155).
    ///
    /// The risk this guards is specific: `build_record` reads `next_sequence`
    /// without advancing it, so a batch that trusts it stamps every record with
    /// the same sequence. That would either be rejected by `insert_record` or,
    /// worse, land out of order — and ordering is one of the properties the
    /// tier comparator checks.
    #[test]
    fn batch_is_equivalent_to_sequential_appends() {
        let p_seq = tmp("seq");
        let mut a = LocalJsonlTransactionLog::open(&p_seq).unwrap();
        let sequential: Vec<_> = (0..5)
            .map(|i| a.append(req(&format!("tx{i}"))).unwrap())
            .collect();

        let p_bat = tmp("bat");
        let mut b = LocalJsonlTransactionLog::open(&p_bat).unwrap();
        let batched = b
            .append_batch((0..5).map(|i| req(&format!("tx{i}"))).collect())
            .unwrap();

        assert_eq!(
            sequential.iter().map(|r| r.sequence).collect::<Vec<_>>(),
            batched.iter().map(|r| r.sequence).collect::<Vec<_>>(),
            "batched sequences must match sequential ones exactly"
        );
        assert_eq!(
            std::fs::read_to_string(&p_seq).unwrap(),
            std::fs::read_to_string(&p_bat).unwrap(),
            "the file a batch writes must be byte-identical to the sequential one"
        );

        // And the batch must be replayable: reopening sees all 5, in order.
        let reopened = LocalJsonlTransactionLog::open(&p_bat).unwrap();
        let replayed = reopened.replay(None);
        assert_eq!(replayed.len(), 5, "batch must survive a cold reopen");
        assert!(
            replayed.windows(2).all(|w| w[1].sequence > w[0].sequence),
            "replayed order must be strictly increasing"
        );

        let _ = std::fs::remove_file(&p_seq);
        let _ = std::fs::remove_file(&p_bat);
    }

    /// A duplicate id inside one batch must be refused, and refused with
    /// NOTHING written — `build_record` cannot see ids used earlier in the same
    /// batch, so this is the gap the batch path has to close itself.
    #[test]
    fn duplicate_within_a_batch_is_refused_and_writes_nothing() {
        let p = tmp("dup");
        let mut log = LocalJsonlTransactionLog::open(&p).unwrap();
        let err = log.append_batch(vec![req("a"), req("b"), req("a")]);
        assert!(
            err.is_err(),
            "a duplicate id inside the batch must be refused"
        );
        assert!(
            !p.exists() || std::fs::read_to_string(&p).unwrap().is_empty(),
            "a refused batch must leave the file untouched"
        );
        assert_eq!(log.replay(None).len(), 0, "index must hold nothing either");
        let _ = std::fs::remove_file(&p);
    }

    #[test]
    fn exhausted_batch_tail_is_rejected_without_changing_the_journal() {
        let p = tmp("sequence-exhaustion");
        let mut log = LocalJsonlTransactionLog::open(&p).unwrap();
        let persisted = log.append(req("persisted")).unwrap();
        let journal_before = std::fs::read(&p).unwrap();
        log.inner.next_sequence = Some(TransactionSequence(u64::MAX - 1));

        let error = log
            .append_batch(vec![req("penultimate"), req("exhausted-tail")])
            .unwrap_err();

        assert!(matches!(error, EhdbError::InvalidState(_)));
        assert_eq!(std::fs::read(&p).unwrap(), journal_before);
        drop(log);

        let reopened = LocalJsonlTransactionLog::open(&p).unwrap();
        assert_eq!(reopened.replay(None), vec![persisted]);

        let _ = std::fs::remove_file(&p);
    }
}
