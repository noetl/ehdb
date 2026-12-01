use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

use ehdb_core::{
    ConsumerName, EhdbError, NamespaceName, Result, StreamName, TenantId, TransactionId,
};
use serde::{Deserialize, Deserializer, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct StreamSequence(u64);

impl StreamSequence {
    pub fn new(value: u64) -> Result<Self> {
        if value == 0 {
            Err(EhdbError::InvalidState(
                "stream sequence must be greater than zero".to_string(),
            ))
        } else {
            Ok(Self(value))
        }
    }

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
    /// stream sequence.
    pub fn next(self) -> Self {
        self.try_next()
            .expect("stream sequence space exhausted at u64::MAX")
    }

    /// The following sequence, or an error once `u64::MAX` has been used.
    pub fn try_next(self) -> Result<Self> {
        self.0.checked_add(1).map(Self).ok_or_else(|| {
            EhdbError::InvalidState("stream sequence space exhausted at u64::MAX".to_string())
        })
    }

    pub fn value(self) -> u64 {
        self.0
    }
}

impl<'de> Deserialize<'de> for StreamSequence {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = u64::deserialize(deserializer)?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Subject(String);

fn has_non_empty_subject_tokens(value: &str) -> bool {
    value.split('.').all(|token| !token.is_empty())
}

impl Subject {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= 256
            && has_non_empty_subject_tokens(&value)
            && value
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-'));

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

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SubjectFilter(String);

impl SubjectFilter {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= 256
            && has_non_empty_subject_tokens(&value)
            && value
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-' | '*' | '>'))
            && value.split('.').enumerate().all(|(index, token)| {
                if token.contains('*') && token != "*" {
                    return false;
                }
                if token.contains('>') && (token != ">" || index != value.split('.').count() - 1) {
                    return false;
                }
                true
            });

        if valid {
            Ok(Self(value))
        } else {
            Err(EhdbError::InvalidIdentifier(value))
        }
    }

    pub fn matches(&self, subject: &Subject) -> bool {
        let filter_tokens = self.0.split('.').collect::<Vec<_>>();
        let subject_tokens = subject.0.split('.').collect::<Vec<_>>();
        let mut filter_index = 0;
        let mut subject_index = 0;

        while filter_index < filter_tokens.len() && subject_index < subject_tokens.len() {
            match filter_tokens[filter_index] {
                ">" => {
                    return filter_index == filter_tokens.len() - 1
                        && subject_index < subject_tokens.len();
                }
                "*" => {
                    filter_index += 1;
                    subject_index += 1;
                }
                token if token == subject_tokens[subject_index] => {
                    filter_index += 1;
                    subject_index += 1;
                }
                _ => return false,
            }
        }

        filter_index == filter_tokens.len() && subject_index == subject_tokens.len()
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RetentionPolicy {
    KeepAll,
    MaxRecords(usize),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamConfig {
    pub tenant: TenantId,
    pub namespace: NamespaceName,
    pub name: StreamName,
    pub retention: RetentionPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamRecord {
    pub sequence: StreamSequence,
    pub subject: Subject,
    pub payload: Vec<u8>,
    pub transaction_id: TransactionId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurableConsumer {
    pub name: ConsumerName,
    pub acked_sequence: Option<StreamSequence>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct StreamKey {
    tenant: TenantId,
    namespace: NamespaceName,
    name: StreamName,
}

fn stream_key(tenant: &TenantId, namespace: &NamespaceName, stream: &StreamName) -> StreamKey {
    StreamKey {
        tenant: tenant.clone(),
        namespace: namespace.clone(),
        name: stream.clone(),
    }
}

fn validate_stream_config(config: &StreamConfig) -> Result<()> {
    validate_stream_coordinates(&config.tenant, &config.namespace, &config.name)?;
    if matches!(config.retention, RetentionPolicy::MaxRecords(0)) {
        return Err(EhdbError::InvalidState(
            "stream max-record retention must be greater than zero".to_string(),
        ));
    }
    Ok(())
}

fn validate_stream_coordinates(
    tenant: &TenantId,
    namespace: &NamespaceName,
    stream: &StreamName,
) -> Result<()> {
    TenantId::new(tenant.as_str()).map(|_| ())?;
    NamespaceName::new(namespace.as_str()).map(|_| ())?;
    StreamName::new(stream.as_str()).map(|_| ())
}

fn validate_consumer(consumer: &ConsumerName) -> Result<()> {
    ConsumerName::new(consumer.as_str()).map(|_| ())
}

fn validate_stream_record(record: &StreamRecord) -> Result<()> {
    Subject::new(record.subject.as_str()).map(|_| ())?;
    TransactionId::new(record.transaction_id.as_str()).map(|_| ())
}

fn map_stream_journal_decode_error(line: usize, err: serde_json::Error) -> EhdbError {
    let message = err.to_string();
    if let Some(value) = message.strip_prefix("invalid identifier: ") {
        let value = value
            .rsplit_once(" at line ")
            .map_or(value, |(identifier, _)| identifier);
        EhdbError::InvalidIdentifier(value.to_string())
    } else {
        EhdbError::Storage(format!("invalid stream log record at line {line}: {err}"))
    }
}

#[derive(Debug, Clone)]
struct StreamState {
    config: StreamConfig,
    next_sequence: StreamSequence,
    records: BTreeMap<StreamSequence, StreamRecord>,
    consumers: BTreeMap<ConsumerName, DurableConsumer>,
}

impl StreamState {
    fn new(config: StreamConfig) -> Self {
        Self {
            config,
            next_sequence: StreamSequence::first(),
            records: BTreeMap::new(),
            consumers: BTreeMap::new(),
        }
    }

    fn enforce_retention(&mut self) {
        let RetentionPolicy::MaxRecords(limit) = self.config.retention else {
            return;
        };

        while self.records.len() > limit {
            if let Some(sequence) = self.records.keys().next().copied() {
                self.records.remove(&sequence);
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct InMemoryStreamLog {
    streams: BTreeMap<StreamKey, StreamState>,
}

impl InMemoryStreamLog {
    pub fn create_stream(&mut self, config: StreamConfig) -> Result<()> {
        validate_stream_config(&config)?;
        self.ensure_stream_absent(&config)?;
        let key = stream_key(&config.tenant, &config.namespace, &config.name);
        self.streams.insert(key, StreamState::new(config));
        Ok(())
    }

    pub fn publish(
        &mut self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        subject: Subject,
        payload: impl Into<Vec<u8>>,
        transaction_id: TransactionId,
    ) -> Result<StreamRecord> {
        validate_stream_coordinates(tenant, namespace, stream)?;
        let record = StreamRecord {
            sequence: self.stream(tenant, namespace, stream)?.next_sequence,
            subject,
            payload: payload.into(),
            transaction_id,
        };

        self.insert_record(tenant, namespace, stream, record.clone())?;
        Ok(record)
    }

    fn insert_record(
        &mut self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        record: StreamRecord,
    ) -> Result<()> {
        validate_stream_record(&record)?;
        let state = self.stream_mut(tenant, namespace, stream)?;
        if record.sequence != state.next_sequence {
            return Err(EhdbError::InvalidState(format!(
                "expected stream sequence {}, got {}",
                state.next_sequence.value(),
                record.sequence.value()
            )));
        }

        // Computed before any mutation so an exhausted sequence space refuses
        // the record instead of storing it and wrapping the cursor to 0.
        let next_sequence = state.next_sequence.try_next()?;
        state.records.insert(record.sequence, record.clone());
        state.next_sequence = next_sequence;
        state.enforce_retention();
        Ok(())
    }

    pub fn create_consumer(
        &mut self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        consumer: ConsumerName,
    ) -> Result<DurableConsumer> {
        validate_stream_coordinates(tenant, namespace, stream)?;
        validate_consumer(&consumer)?;
        self.ensure_consumer_absent(tenant, namespace, stream, &consumer)?;
        let state = self.stream_mut(tenant, namespace, stream)?;

        let durable = DurableConsumer {
            name: consumer.clone(),
            acked_sequence: None,
        };
        state.consumers.insert(consumer, durable.clone());
        Ok(durable)
    }

    pub fn replay(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        after: Option<StreamSequence>,
    ) -> Result<Vec<StreamRecord>> {
        self.replay_records(tenant, namespace, stream, after, None)
    }

    pub fn replay_matching(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        subject_filter: &SubjectFilter,
        after: Option<StreamSequence>,
    ) -> Result<Vec<StreamRecord>> {
        self.replay_records(tenant, namespace, stream, after, Some(subject_filter))
    }

    fn replay_records(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        after: Option<StreamSequence>,
        subject_filter: Option<&SubjectFilter>,
    ) -> Result<Vec<StreamRecord>> {
        let state = self.stream(tenant, namespace, stream)?;
        Ok(state
            .records
            .iter()
            .filter(|(sequence, _)| after.is_none_or(|cursor| **sequence > cursor))
            .filter(|(_, record)| {
                subject_filter.is_none_or(|filter| filter.matches(&record.subject))
            })
            .map(|(_, record)| record.clone())
            .collect())
    }

    pub fn replay_for_consumer(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        consumer: &ConsumerName,
    ) -> Result<Vec<StreamRecord>> {
        let state = self.stream(tenant, namespace, stream)?;
        let consumer = state
            .consumers
            .get(consumer)
            .ok_or_else(|| EhdbError::NotFound(consumer.to_string()))?;
        self.replay(tenant, namespace, stream, consumer.acked_sequence)
    }

    pub fn replay_matching_for_consumer(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        consumer: &ConsumerName,
        subject_filter: &SubjectFilter,
    ) -> Result<Vec<StreamRecord>> {
        let state = self.stream(tenant, namespace, stream)?;
        let consumer = state
            .consumers
            .get(consumer)
            .ok_or_else(|| EhdbError::NotFound(consumer.to_string()))?;
        self.replay_matching(
            tenant,
            namespace,
            stream,
            subject_filter,
            consumer.acked_sequence,
        )
    }

    pub fn ack(
        &mut self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        consumer: &ConsumerName,
        sequence: StreamSequence,
    ) -> Result<DurableConsumer> {
        validate_stream_coordinates(tenant, namespace, stream)?;
        validate_consumer(consumer)?;
        self.validate_ack(tenant, namespace, stream, consumer, sequence)?;
        let state = self.stream_mut(tenant, namespace, stream)?;
        let consumer_state = state
            .consumers
            .get_mut(consumer)
            .ok_or_else(|| EhdbError::NotFound(consumer.to_string()))?;

        consumer_state.acked_sequence = Some(sequence);
        Ok(consumer_state.clone())
    }

    pub fn stream_count(&self) -> usize {
        self.streams.len()
    }

    pub fn record_count(&self) -> usize {
        self.streams
            .values()
            .map(|stream| stream.records.len())
            .sum()
    }

    pub fn consumer_count(&self) -> usize {
        self.streams
            .values()
            .map(|stream| stream.consumers.len())
            .sum()
    }

    /// Read-only lookup of a durable consumer, including its ack cursor.
    ///
    /// Returns `NotFound` when either the stream or the consumer is absent.
    /// This is the read side of the durable-consumer contract: callers that
    /// need the current ack cursor without mutating it (e.g. reporting the
    /// cursor position on a bounded pull) use this instead of `ack`.
    pub fn consumer(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        consumer: &ConsumerName,
    ) -> Result<DurableConsumer> {
        let state = self.stream(tenant, namespace, stream)?;
        state
            .consumers
            .get(consumer)
            .cloned()
            .ok_or_else(|| EhdbError::NotFound(consumer.to_string()))
    }

    fn ensure_stream_absent(&self, config: &StreamConfig) -> Result<()> {
        let key = stream_key(&config.tenant, &config.namespace, &config.name);
        if self.streams.contains_key(&key) {
            return Err(EhdbError::AlreadyExists(format!(
                "{}.{}.{}",
                key.tenant, key.namespace, key.name
            )));
        }

        Ok(())
    }

    fn ensure_consumer_absent(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        consumer: &ConsumerName,
    ) -> Result<()> {
        let state = self.stream(tenant, namespace, stream)?;
        if state.consumers.contains_key(consumer) {
            return Err(EhdbError::AlreadyExists(consumer.to_string()));
        }

        Ok(())
    }

    fn validate_ack(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        consumer: &ConsumerName,
        sequence: StreamSequence,
    ) -> Result<()> {
        let state = self.stream(tenant, namespace, stream)?;
        if !state.records.contains_key(&sequence) {
            return Err(EhdbError::NotFound(format!(
                "stream sequence {}",
                sequence.value()
            )));
        }

        let consumer_state = state
            .consumers
            .get(consumer)
            .ok_or_else(|| EhdbError::NotFound(consumer.to_string()))?;

        if consumer_state
            .acked_sequence
            .is_some_and(|acked| sequence < acked)
        {
            return Err(EhdbError::InvalidState(format!(
                "cannot move consumer {} cursor backwards from {} to {}",
                consumer,
                consumer_state.acked_sequence.unwrap().value(),
                sequence.value()
            )));
        }

        Ok(())
    }

    fn stream(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
    ) -> Result<&StreamState> {
        let key = StreamKey {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
        };
        self.streams
            .get(&key)
            .ok_or_else(|| EhdbError::NotFound(format!("{tenant}.{namespace}.{stream}")))
    }

    fn stream_mut(
        &mut self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
    ) -> Result<&mut StreamState> {
        let key = StreamKey {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
        };
        self.streams
            .get_mut(&key)
            .ok_or_else(|| EhdbError::NotFound(format!("{tenant}.{namespace}.{stream}")))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum StreamJournalEntry {
    CreateStream {
        config: StreamConfig,
    },
    CreateConsumer {
        tenant: TenantId,
        namespace: NamespaceName,
        stream: StreamName,
        consumer: ConsumerName,
    },
    Publish {
        tenant: TenantId,
        namespace: NamespaceName,
        stream: StreamName,
        record: StreamRecord,
    },
    Ack {
        tenant: TenantId,
        namespace: NamespaceName,
        stream: StreamName,
        consumer: ConsumerName,
        sequence: StreamSequence,
    },
}

#[derive(Debug)]
pub struct LocalJsonlStreamLog {
    path: PathBuf,
    inner: InMemoryStreamLog,
    /// Applied before the first append; see `ehdb_core::journal::TailRepair`.
    repair: ehdb_core::journal::TailRepair,
}

impl LocalJsonlStreamLog {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let mut inner = InMemoryStreamLog::default();

        // A torn final line (a crash mid-append) is skipped and cut off, and a
        // final record missing its newline is terminated, so one crash cannot
        // make the journal unopenable — the #262 rule the transaction log
        // already had, applied here too (noetl/ehdb#426). See
        // `ehdb_core::journal::read_jsonl` for what is and is not tolerated.
        let read = ehdb_core::journal::read_jsonl::<StreamJournalEntry>(
            &path,
            map_stream_journal_decode_error,
        )?;
        for (_, entry) in read.entries {
            apply_journal_entry(&mut inner, entry)?;
        }

        Ok(Self {
            path,
            inner,
            repair: read.repair,
        })
    }

    pub fn create_stream(&mut self, config: StreamConfig) -> Result<()> {
        validate_stream_config(&config)?;
        self.inner.ensure_stream_absent(&config)?;
        let entry = StreamJournalEntry::CreateStream {
            config: config.clone(),
        };
        self.append_entry_to_disk(&entry)?;
        self.inner.create_stream(config)
    }

    pub fn create_consumer(
        &mut self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        consumer: ConsumerName,
    ) -> Result<DurableConsumer> {
        validate_stream_coordinates(tenant, namespace, stream)?;
        validate_consumer(&consumer)?;
        self.inner
            .ensure_consumer_absent(tenant, namespace, stream, &consumer)?;
        let entry = StreamJournalEntry::CreateConsumer {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            stream: stream.clone(),
            consumer: consumer.clone(),
        };
        self.append_entry_to_disk(&entry)?;
        self.inner
            .create_consumer(tenant, namespace, stream, consumer)
    }

    pub fn publish(
        &mut self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        subject: Subject,
        payload: impl Into<Vec<u8>>,
        transaction_id: TransactionId,
    ) -> Result<StreamRecord> {
        validate_stream_coordinates(tenant, namespace, stream)?;
        let record = StreamRecord {
            sequence: self.inner.stream(tenant, namespace, stream)?.next_sequence,
            subject,
            payload: payload.into(),
            transaction_id,
        };
        validate_stream_record(&record)?;
        // `insert_record` also checks this, but the durable path must reject an
        // exhausted sequence before the journal is changed.
        record.sequence.try_next()?;
        let entry = StreamJournalEntry::Publish {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            stream: stream.clone(),
            record: record.clone(),
        };
        self.append_entry_to_disk(&entry)?;
        self.inner
            .insert_record(tenant, namespace, stream, record.clone())?;
        Ok(record)
    }

    pub fn replay(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        after: Option<StreamSequence>,
    ) -> Result<Vec<StreamRecord>> {
        self.inner.replay(tenant, namespace, stream, after)
    }

    pub fn replay_matching(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        subject_filter: &SubjectFilter,
        after: Option<StreamSequence>,
    ) -> Result<Vec<StreamRecord>> {
        self.inner
            .replay_matching(tenant, namespace, stream, subject_filter, after)
    }

    pub fn replay_for_consumer(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        consumer: &ConsumerName,
    ) -> Result<Vec<StreamRecord>> {
        self.inner
            .replay_for_consumer(tenant, namespace, stream, consumer)
    }

    pub fn replay_matching_for_consumer(
        &self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        consumer: &ConsumerName,
        subject_filter: &SubjectFilter,
    ) -> Result<Vec<StreamRecord>> {
        self.inner
            .replay_matching_for_consumer(tenant, namespace, stream, consumer, subject_filter)
    }

    pub fn ack(
        &mut self,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        consumer: &ConsumerName,
        sequence: StreamSequence,
    ) -> Result<DurableConsumer> {
        validate_stream_coordinates(tenant, namespace, stream)?;
        validate_consumer(consumer)?;
        self.inner
            .validate_ack(tenant, namespace, stream, consumer, sequence)?;
        let entry = StreamJournalEntry::Ack {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            stream: stream.clone(),
            consumer: consumer.clone(),
            sequence,
        };
        self.append_entry_to_disk(&entry)?;
        self.inner
            .ack(tenant, namespace, stream, consumer, sequence)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn append_entry_to_disk(&mut self, entry: &StreamJournalEntry) -> Result<()> {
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

fn apply_journal_entry(inner: &mut InMemoryStreamLog, entry: StreamJournalEntry) -> Result<()> {
    match entry {
        StreamJournalEntry::CreateStream { config } => inner.create_stream(config),
        StreamJournalEntry::CreateConsumer {
            tenant,
            namespace,
            stream,
            consumer,
        } => inner
            .create_consumer(&tenant, &namespace, &stream, consumer)
            .map(|_| ()),
        StreamJournalEntry::Publish {
            tenant,
            namespace,
            stream,
            record,
        } => inner.insert_record(&tenant, &namespace, &stream, record),
        StreamJournalEntry::Ack {
            tenant,
            namespace,
            stream,
            consumer,
            sequence,
        } => inner
            .ack(&tenant, &namespace, &stream, &consumer, sequence)
            .map(|_| ()),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };

    use super::*;

    #[test]
    fn stream_sequence_refuses_to_wrap() {
        let last = StreamSequence::new(u64::MAX).unwrap();
        assert!(matches!(last.try_next(), Err(EhdbError::InvalidState(_))));
        assert_eq!(StreamSequence::first().try_next().unwrap().value(), 2);
        assert_eq!(StreamSequence::first().next().value(), 2);
    }

    fn ids() -> (TenantId, NamespaceName, StreamName) {
        (
            TenantId::new("tenant-a").unwrap(),
            NamespaceName::new("system").unwrap(),
            StreamName::new("execution-events").unwrap(),
        )
    }

    fn temp_log_path(test_name: &str) -> PathBuf {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "ehdb-stream-{test_name}-{}-{suffix}.jsonl",
            std::process::id()
        ))
    }

    fn write_journal_with_invalid_record_subject(
        path: &Path,
        tenant: &TenantId,
        namespace: &NamespaceName,
        stream: &StreamName,
        subject: &str,
    ) {
        let entries = [
            StreamJournalEntry::CreateStream {
                config: StreamConfig {
                    tenant: tenant.clone(),
                    namespace: namespace.clone(),
                    name: stream.clone(),
                    retention: RetentionPolicy::KeepAll,
                },
            },
            StreamJournalEntry::Publish {
                tenant: tenant.clone(),
                namespace: namespace.clone(),
                stream: stream.clone(),
                record: StreamRecord {
                    sequence: StreamSequence::first(),
                    subject: Subject(subject.to_string()),
                    payload: b"event".to_vec(),
                    transaction_id: TransactionId::new("txn-0001").unwrap(),
                },
            },
        ];
        let text = entries
            .iter()
            .map(|entry| serde_json::to_string(entry).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(path, format!("{text}\n")).unwrap();
    }

    fn write_raw_journal(path: &Path, entries: &[serde_json::Value]) {
        let text = entries
            .iter()
            .map(serde_json::Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(path, format!("{text}\n")).unwrap();
    }

    fn create_stream_json(
        tenant: impl AsRef<str>,
        namespace: impl AsRef<str>,
        stream: impl AsRef<str>,
    ) -> serde_json::Value {
        serde_json::json!({
            "CreateStream": {
                "config": {
                    "tenant": tenant.as_ref(),
                    "namespace": namespace.as_ref(),
                    "name": stream.as_ref(),
                    "retention": "KeepAll"
                }
            }
        })
    }

    fn create_consumer_json(
        tenant: impl AsRef<str>,
        namespace: impl AsRef<str>,
        stream: impl AsRef<str>,
        consumer: impl AsRef<str>,
    ) -> serde_json::Value {
        serde_json::json!({
            "CreateConsumer": {
                "tenant": tenant.as_ref(),
                "namespace": namespace.as_ref(),
                "stream": stream.as_ref(),
                "consumer": consumer.as_ref()
            }
        })
    }

    fn publish_json(
        tenant: impl AsRef<str>,
        namespace: impl AsRef<str>,
        stream: impl AsRef<str>,
        subject: impl AsRef<str>,
        transaction_id: impl AsRef<str>,
    ) -> serde_json::Value {
        serde_json::json!({
            "Publish": {
                "tenant": tenant.as_ref(),
                "namespace": namespace.as_ref(),
                "stream": stream.as_ref(),
                "record": {
                    "sequence": 1,
                    "subject": subject.as_ref(),
                    "payload": [101, 118, 101, 110, 116],
                    "transaction_id": transaction_id.as_ref()
                }
            }
        })
    }

    fn ack_json(
        tenant: impl AsRef<str>,
        namespace: impl AsRef<str>,
        stream: impl AsRef<str>,
        consumer: impl AsRef<str>,
        sequence: u64,
    ) -> serde_json::Value {
        serde_json::json!({
            "Ack": {
                "tenant": tenant.as_ref(),
                "namespace": namespace.as_ref(),
                "stream": stream.as_ref(),
                "consumer": consumer.as_ref(),
                "sequence": sequence
            }
        })
    }

    #[test]
    fn publishes_and_replays_noetl_subjects() {
        let (tenant, namespace, stream) = ids();
        let mut log = InMemoryStreamLog::default();
        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::KeepAll,
        })
        .unwrap();

        let first = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.execution.command.completed").unwrap(),
                b"{\"execution_id\":\"exec-1\"}".to_vec(),
                TransactionId::new("txn-0001").unwrap(),
            )
            .unwrap();
        let second = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.execution.playbook.completed").unwrap(),
                b"{\"execution_id\":\"exec-1\"}".to_vec(),
                TransactionId::new("txn-0002").unwrap(),
            )
            .unwrap();

        assert_eq!(first.sequence.value(), 1);
        assert_eq!(second.sequence.value(), 2);
        assert_eq!(
            log.replay(&tenant, &namespace, &stream, Some(first.sequence))
                .unwrap(),
            vec![second]
        );
    }

    #[test]
    fn subject_filters_match_exact_single_token_and_tail_wildcards() {
        let command = Subject::new("noetl.execution.command.completed").unwrap();
        let command_prefix = Subject::new("noetl.execution.command").unwrap();
        let playbook = Subject::new("noetl.execution.playbook.completed").unwrap();
        let exact = SubjectFilter::new("noetl.execution.command.completed").unwrap();
        let single_token = SubjectFilter::new("noetl.execution.*.completed").unwrap();
        let tail = SubjectFilter::new("noetl.execution.>").unwrap();
        let zero_tail = SubjectFilter::new("noetl.execution.command.>").unwrap();

        assert!(exact.matches(&command));
        assert!(!exact.matches(&playbook));
        assert!(single_token.matches(&command));
        assert!(single_token.matches(&playbook));
        assert!(tail.matches(&command));
        assert!(tail.matches(&playbook));
        assert!(zero_tail.matches(&command));
        assert!(!zero_tail.matches(&command_prefix));
        assert!(SubjectFilter::new("noetl.>.completed").is_err());
        assert!(SubjectFilter::new("noetl.execution.command>").is_err());
        assert!(SubjectFilter::new("noetl.execution.*suffix").is_err());
    }

    #[test]
    fn replays_records_matching_subject_filter_after_cursor() {
        let (tenant, namespace, stream) = ids();
        let mut log = InMemoryStreamLog::default();
        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::KeepAll,
        })
        .unwrap();

        let first_command = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.execution.command.started").unwrap(),
                b"command-started".to_vec(),
                TransactionId::new("txn-0001").unwrap(),
            )
            .unwrap();
        let playbook = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.execution.playbook.completed").unwrap(),
                b"playbook-completed".to_vec(),
                TransactionId::new("txn-0002").unwrap(),
            )
            .unwrap();
        let second_command = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.execution.command.completed").unwrap(),
                b"command-completed".to_vec(),
                TransactionId::new("txn-0003").unwrap(),
            )
            .unwrap();

        let command_filter = SubjectFilter::new("noetl.execution.command.*").unwrap();
        let execution_filter = SubjectFilter::new("noetl.execution.>").unwrap();

        assert_eq!(
            log.replay_matching(&tenant, &namespace, &stream, &command_filter, None)
                .unwrap(),
            vec![first_command.clone(), second_command.clone()]
        );
        assert_eq!(
            log.replay_matching(
                &tenant,
                &namespace,
                &stream,
                &execution_filter,
                Some(first_command.sequence),
            )
            .unwrap(),
            vec![playbook, second_command]
        );
    }

    #[test]
    fn durable_consumer_resumes_after_ack() {
        let (tenant, namespace, stream) = ids();
        let consumer = ConsumerName::new("materializer").unwrap();
        let mut log = InMemoryStreamLog::default();
        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::KeepAll,
        })
        .unwrap();
        log.create_consumer(&tenant, &namespace, &stream, consumer.clone())
            .unwrap();

        let first = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.command").unwrap(),
                b"command-1".to_vec(),
                TransactionId::new("txn-0001").unwrap(),
            )
            .unwrap();
        let second = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.event").unwrap(),
                b"event-1".to_vec(),
                TransactionId::new("txn-0002").unwrap(),
            )
            .unwrap();

        log.ack(&tenant, &namespace, &stream, &consumer, first.sequence)
            .unwrap();

        assert_eq!(
            log.replay_for_consumer(&tenant, &namespace, &stream, &consumer)
                .unwrap(),
            vec![second]
        );
    }

    #[test]
    fn durable_consumer_replays_matching_subjects_after_ack() {
        let (tenant, namespace, stream) = ids();
        let consumer = ConsumerName::new("materializer").unwrap();
        let missing_consumer = ConsumerName::new("missing-materializer").unwrap();
        let mut log = InMemoryStreamLog::default();
        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::KeepAll,
        })
        .unwrap();
        log.create_consumer(&tenant, &namespace, &stream, consumer.clone())
            .unwrap();

        let first_command = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.execution.command.started").unwrap(),
                b"command-started".to_vec(),
                TransactionId::new("txn-0001").unwrap(),
            )
            .unwrap();
        log.publish(
            &tenant,
            &namespace,
            &stream,
            Subject::new("noetl.execution.playbook.completed").unwrap(),
            b"playbook-completed".to_vec(),
            TransactionId::new("txn-0002").unwrap(),
        )
        .unwrap();
        let second_command = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.execution.command.completed").unwrap(),
                b"command-completed".to_vec(),
                TransactionId::new("txn-0003").unwrap(),
            )
            .unwrap();
        log.ack(
            &tenant,
            &namespace,
            &stream,
            &consumer,
            first_command.sequence,
        )
        .unwrap();

        let command_filter = SubjectFilter::new("noetl.execution.command.*").unwrap();
        let matched = log
            .replay_matching_for_consumer(&tenant, &namespace, &stream, &consumer, &command_filter)
            .unwrap();

        assert_eq!(matched, vec![second_command.clone()]);
        assert_eq!(
            log.replay_for_consumer(&tenant, &namespace, &stream, &consumer)
                .unwrap()
                .len(),
            2
        );
        assert!(matches!(
            log.replay_matching_for_consumer(
                &tenant,
                &namespace,
                &stream,
                &missing_consumer,
                &command_filter,
            )
            .unwrap_err(),
            EhdbError::NotFound(_)
        ));
    }

    #[test]
    fn retention_limits_records() {
        let (tenant, namespace, stream) = ids();
        let mut log = InMemoryStreamLog::default();
        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::MaxRecords(1),
        })
        .unwrap();

        log.publish(
            &tenant,
            &namespace,
            &stream,
            Subject::new("noetl.event").unwrap(),
            b"first".to_vec(),
            TransactionId::new("txn-0001").unwrap(),
        )
        .unwrap();
        let retained = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.event").unwrap(),
                b"second".to_vec(),
                TransactionId::new("txn-0002").unwrap(),
            )
            .unwrap();

        assert_eq!(
            log.replay(&tenant, &namespace, &stream, None).unwrap(),
            vec![retained]
        );
    }

    #[test]
    fn rejects_zero_max_record_retention() {
        let (tenant, namespace, stream) = ids();
        let mut log = InMemoryStreamLog::default();
        let error = log
            .create_stream(StreamConfig {
                tenant,
                namespace,
                name: stream,
                retention: RetentionPolicy::MaxRecords(0),
            })
            .unwrap_err();

        assert!(matches!(error, EhdbError::InvalidState(_)));
    }

    #[test]
    fn rejects_duplicate_stream_and_consumer() {
        let (tenant, namespace, stream) = ids();
        let consumer = ConsumerName::new("materializer").unwrap();
        let mut log = InMemoryStreamLog::default();
        let config = StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::KeepAll,
        };

        log.create_stream(config.clone()).unwrap();
        assert!(matches!(
            log.create_stream(config).unwrap_err(),
            EhdbError::AlreadyExists(_)
        ));

        log.create_consumer(&tenant, &namespace, &stream, consumer.clone())
            .unwrap();
        assert!(matches!(
            log.create_consumer(&tenant, &namespace, &stream, consumer)
                .unwrap_err(),
            EhdbError::AlreadyExists(_)
        ));
    }

    #[test]
    fn ack_cannot_move_consumer_cursor_backwards() {
        let (tenant, namespace, stream) = ids();
        let consumer = ConsumerName::new("materializer").unwrap();
        let mut log = InMemoryStreamLog::default();
        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::KeepAll,
        })
        .unwrap();
        log.create_consumer(&tenant, &namespace, &stream, consumer.clone())
            .unwrap();

        let first = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.event").unwrap(),
                b"first".to_vec(),
                TransactionId::new("txn-0001").unwrap(),
            )
            .unwrap();
        let second = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.event").unwrap(),
                b"second".to_vec(),
                TransactionId::new("txn-0002").unwrap(),
            )
            .unwrap();

        log.ack(&tenant, &namespace, &stream, &consumer, second.sequence)
            .unwrap();
        let error = log
            .ack(&tenant, &namespace, &stream, &consumer, first.sequence)
            .unwrap_err();

        assert!(matches!(error, EhdbError::InvalidState(_)));
    }

    #[test]
    fn rejects_invalid_subjects() {
        assert!(Subject::new("noetl.event").is_ok());
        assert!(Subject::new("noetl event").is_err());
        assert!(Subject::new("").is_err());
        assert!(Subject::new(".noetl.event").is_err());
        assert!(Subject::new("noetl..event").is_err());
        assert!(Subject::new("noetl.event.").is_err());
        assert!(Subject::new("noetl.*").is_err());
        assert!(Subject::new("noetl.>").is_err());
        assert!(SubjectFilter::new(".noetl.*").is_err());
        assert!(SubjectFilter::new("noetl..*").is_err());
        assert!(SubjectFilter::new("noetl.*.").is_err());
        assert!(SubjectFilter::new("noetl.*").is_ok());
        assert!(SubjectFilter::new("noetl.>").is_ok());
        assert!(StreamSequence::new(0).is_err());
        assert_eq!(StreamSequence::new(1).unwrap(), StreamSequence::first());
    }

    #[test]
    fn stream_sequence_deserialization_rejects_zero_values() {
        assert_eq!(
            serde_json::from_str::<StreamSequence>("1").unwrap(),
            StreamSequence::first()
        );
        assert!(serde_json::from_str::<StreamSequence>("0").is_err());
    }

    #[test]
    fn local_jsonl_log_replays_records_and_consumer_cursor_after_reopen() {
        let path = temp_log_path("restart");
        let (tenant, namespace, stream) = ids();
        let consumer = ConsumerName::new("materializer").unwrap();
        let mut log = LocalJsonlStreamLog::open(&path).unwrap();

        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::KeepAll,
        })
        .unwrap();
        log.create_consumer(&tenant, &namespace, &stream, consumer.clone())
            .unwrap();
        let first = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.command").unwrap(),
                b"command-1".to_vec(),
                TransactionId::new("txn-0001").unwrap(),
            )
            .unwrap();
        let second = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.event").unwrap(),
                b"event-1".to_vec(),
                TransactionId::new("txn-0002").unwrap(),
            )
            .unwrap();
        log.ack(&tenant, &namespace, &stream, &consumer, first.sequence)
            .unwrap();
        drop(log);

        let mut reopened = LocalJsonlStreamLog::open(&path).unwrap();
        assert_eq!(
            reopened
                .replay_for_consumer(&tenant, &namespace, &stream, &consumer)
                .unwrap(),
            vec![second]
        );
        assert_eq!(reopened.path(), path.as_path());

        let third = reopened
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.event").unwrap(),
                b"event-2".to_vec(),
                TransactionId::new("txn-0003").unwrap(),
            )
            .unwrap();
        assert_eq!(third.sequence.value(), 3);

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_publish_rejects_exhaustion_without_changing_the_journal() {
        let path = temp_log_path("sequence-exhaustion");
        let (tenant, namespace, stream) = ids();
        let mut log = LocalJsonlStreamLog::open(&path).unwrap();
        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::KeepAll,
        })
        .unwrap();
        let journal_before = fs::read(&path).unwrap();
        log.inner
            .stream_mut(&tenant, &namespace, &stream)
            .unwrap()
            .next_sequence = StreamSequence::new(u64::MAX).unwrap();

        let error = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.event").unwrap(),
                b"event".to_vec(),
                TransactionId::new("txn-exhausted").unwrap(),
            )
            .unwrap_err();

        assert!(matches!(error, EhdbError::InvalidState(_)));
        assert_eq!(fs::read(&path).unwrap(), journal_before);
        drop(log);

        let reopened = LocalJsonlStreamLog::open(&path).unwrap();
        assert!(reopened
            .replay(&tenant, &namespace, &stream, None)
            .unwrap()
            .is_empty());

        fs::remove_file(path).unwrap();
    }

    /// noetl/ehdb#426: a crash mid-append used to fail every later open of the
    /// stream journal. The torn tail is skipped and cut, and appends continue.
    #[test]
    fn local_jsonl_log_survives_a_torn_tail_and_keeps_appending() {
        use std::io::Write as _;
        let path = temp_log_path("torn-tail");
        let (tenant, namespace, stream) = ids();
        let mut log = LocalJsonlStreamLog::open(&path).unwrap();
        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::KeepAll,
        })
        .unwrap();
        let publish = |log: &mut LocalJsonlStreamLog, txn: &str| {
            log.publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.event").unwrap(),
                b"e".to_vec(),
                TransactionId::new(txn).unwrap(),
            )
            .unwrap()
        };
        publish(&mut log, "txn-0001");
        drop(log);
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{\"Publish\":{\"tenant\":")
            .unwrap();

        let mut log = LocalJsonlStreamLog::open(&path).expect("a torn tail must not fail the open");
        let second = publish(&mut log, "txn-0002");
        assert_eq!(second.sequence.value(), 2);
        drop(log);
        LocalJsonlStreamLog::open(&path).expect("one crash + one append must reopen");
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_wildcard_subjects_on_replay() {
        let path = temp_log_path("wildcard-subject");
        let (tenant, namespace, stream) = ids();
        write_journal_with_invalid_record_subject(&path, &tenant, &namespace, &stream, "noetl.*");

        let error = LocalJsonlStreamLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_empty_token_subjects_on_replay() {
        let path = temp_log_path("empty-token-subject");
        let (tenant, namespace, stream) = ids();
        write_journal_with_invalid_record_subject(
            &path,
            &tenant,
            &namespace,
            &stream,
            "noetl..event",
        );

        let error = LocalJsonlStreamLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_zero_stream_sequence_on_replay() {
        let path = temp_log_path("zero-sequence");
        let (tenant, namespace, stream) = ids();
        let mut publish = publish_json(
            tenant.as_str(),
            namespace.as_str(),
            stream.as_str(),
            "noetl.event",
            "txn-0001",
        );
        publish["Publish"]["record"]["sequence"] = serde_json::json!(0);
        write_raw_journal(
            &path,
            &[
                create_stream_json(tenant.as_str(), namespace.as_str(), stream.as_str()),
                publish,
            ],
        );

        let error = LocalJsonlStreamLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::Storage(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_zero_ack_sequence_on_replay() {
        let path = temp_log_path("zero-ack-sequence");
        let (tenant, namespace, stream) = ids();
        let consumer = ConsumerName::new("materializer").unwrap();
        write_raw_journal(
            &path,
            &[
                create_stream_json(tenant.as_str(), namespace.as_str(), stream.as_str()),
                create_consumer_json(
                    tenant.as_str(),
                    namespace.as_str(),
                    stream.as_str(),
                    consumer.as_str(),
                ),
                ack_json(
                    tenant.as_str(),
                    namespace.as_str(),
                    stream.as_str(),
                    consumer.as_str(),
                    0,
                ),
            ],
        );

        let error = LocalJsonlStreamLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::Storage(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_unknown_journal_fields_on_replay() {
        let (tenant, namespace, stream) = ids();
        let consumer = ConsumerName::new("materializer").unwrap();

        let mut create_stream =
            create_stream_json(tenant.as_str(), namespace.as_str(), stream.as_str());
        create_stream["CreateStream"]["unexpected"] = serde_json::json!("field");

        let mut create_stream_config =
            create_stream_json(tenant.as_str(), namespace.as_str(), stream.as_str());
        create_stream_config["CreateStream"]["config"]["unexpected"] = serde_json::json!("field");

        let mut create_consumer = create_consumer_json(
            tenant.as_str(),
            namespace.as_str(),
            stream.as_str(),
            consumer.as_str(),
        );
        create_consumer["CreateConsumer"]["unexpected"] = serde_json::json!("field");

        let mut publish = publish_json(
            tenant.as_str(),
            namespace.as_str(),
            stream.as_str(),
            "noetl.event",
            "txn-0001",
        );
        publish["Publish"]["record"]["unexpected"] = serde_json::json!("field");

        let mut ack = ack_json(
            tenant.as_str(),
            namespace.as_str(),
            stream.as_str(),
            consumer.as_str(),
            1,
        );
        ack["Ack"]["unexpected"] = serde_json::json!("field");

        for (case, entries) in [
            ("create-stream", vec![create_stream]),
            ("create-stream-config", vec![create_stream_config]),
            (
                "create-consumer",
                vec![
                    create_stream_json(tenant.as_str(), namespace.as_str(), stream.as_str()),
                    create_consumer,
                ],
            ),
            (
                "publish-record",
                vec![
                    create_stream_json(tenant.as_str(), namespace.as_str(), stream.as_str()),
                    publish,
                ],
            ),
            (
                "ack",
                vec![
                    create_stream_json(tenant.as_str(), namespace.as_str(), stream.as_str()),
                    create_consumer_json(
                        tenant.as_str(),
                        namespace.as_str(),
                        stream.as_str(),
                        consumer.as_str(),
                    ),
                    publish_json(
                        tenant.as_str(),
                        namespace.as_str(),
                        stream.as_str(),
                        "noetl.event",
                        "txn-0001",
                    ),
                    ack,
                ],
            ),
        ] {
            let path = temp_log_path(&format!("unknown-journal-field-{case}"));
            write_raw_journal(&path, &entries);

            assert!(matches!(
                LocalJsonlStreamLog::open(&path).unwrap_err(),
                EhdbError::Storage(_)
            ));
            fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn local_jsonl_log_rejects_invalid_stream_config_identifiers_on_replay() {
        let path = temp_log_path("invalid-config-identifier");
        let (_, namespace, stream) = ids();
        write_raw_journal(
            &path,
            &[create_stream_json(
                "tenant a",
                namespace.as_str(),
                stream.as_str(),
            )],
        );

        let error = LocalJsonlStreamLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_invalid_consumer_identifiers_on_replay() {
        let path = temp_log_path("invalid-consumer-identifier");
        let (tenant, namespace, stream) = ids();
        write_raw_journal(
            &path,
            &[
                create_stream_json(tenant.as_str(), namespace.as_str(), stream.as_str()),
                create_consumer_json(
                    tenant.as_str(),
                    namespace.as_str(),
                    stream.as_str(),
                    "bad consumer",
                ),
            ],
        );

        let error = LocalJsonlStreamLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_invalid_publish_identifiers_on_replay() {
        let path = temp_log_path("invalid-publish-identifier");
        let (tenant, namespace, stream) = ids();
        write_raw_journal(
            &path,
            &[
                create_stream_json(tenant.as_str(), namespace.as_str(), stream.as_str()),
                publish_json(
                    tenant.as_str(),
                    namespace.as_str(),
                    stream.as_str(),
                    "noetl.event",
                    "txn bad",
                ),
            ],
        );

        let error = LocalJsonlStreamLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_invalid_ack_coordinates_on_replay() {
        let path = temp_log_path("invalid-ack-coordinate");
        let (tenant, namespace, stream) = ids();
        write_raw_journal(
            &path,
            &[
                create_stream_json(tenant.as_str(), namespace.as_str(), stream.as_str()),
                create_consumer_json(
                    tenant.as_str(),
                    namespace.as_str(),
                    stream.as_str(),
                    "materializer",
                ),
                publish_json(
                    tenant.as_str(),
                    namespace.as_str(),
                    stream.as_str(),
                    "noetl.event",
                    "txn-0001",
                ),
                ack_json(
                    "tenant a",
                    namespace.as_str(),
                    stream.as_str(),
                    "materializer",
                    1,
                ),
            ],
        );

        let error = LocalJsonlStreamLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::InvalidIdentifier(_)));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_replays_matching_consumer_subjects_after_reopen() {
        let path = temp_log_path("consumer-subject-filter-replay");
        let (tenant, namespace, stream) = ids();
        let consumer = ConsumerName::new("materializer").unwrap();
        let mut log = LocalJsonlStreamLog::open(&path).unwrap();

        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::KeepAll,
        })
        .unwrap();
        log.create_consumer(&tenant, &namespace, &stream, consumer.clone())
            .unwrap();
        let first_command = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.execution.command.started").unwrap(),
                b"command-started".to_vec(),
                TransactionId::new("txn-0001").unwrap(),
            )
            .unwrap();
        log.publish(
            &tenant,
            &namespace,
            &stream,
            Subject::new("noetl.execution.playbook.completed").unwrap(),
            b"playbook-completed".to_vec(),
            TransactionId::new("txn-0002").unwrap(),
        )
        .unwrap();
        let second_command = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.execution.command.completed").unwrap(),
                b"command-completed".to_vec(),
                TransactionId::new("txn-0003").unwrap(),
            )
            .unwrap();
        log.ack(
            &tenant,
            &namespace,
            &stream,
            &consumer,
            first_command.sequence,
        )
        .unwrap();
        drop(log);

        let reopened = LocalJsonlStreamLog::open(&path).unwrap();
        let command_filter = SubjectFilter::new("noetl.execution.command.*").unwrap();

        assert_eq!(
            reopened
                .replay_matching_for_consumer(
                    &tenant,
                    &namespace,
                    &stream,
                    &consumer,
                    &command_filter,
                )
                .unwrap(),
            vec![second_command]
        );

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_replays_records_matching_subject_filter_after_reopen() {
        let path = temp_log_path("subject-filter-replay");
        let (tenant, namespace, stream) = ids();
        let mut log = LocalJsonlStreamLog::open(&path).unwrap();

        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::KeepAll,
        })
        .unwrap();
        let first_command = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.execution.command.started").unwrap(),
                b"command-started".to_vec(),
                TransactionId::new("txn-0001").unwrap(),
            )
            .unwrap();
        log.publish(
            &tenant,
            &namespace,
            &stream,
            Subject::new("noetl.execution.playbook.completed").unwrap(),
            b"playbook-completed".to_vec(),
            TransactionId::new("txn-0002").unwrap(),
        )
        .unwrap();
        let second_command = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.execution.command.completed").unwrap(),
                b"command-completed".to_vec(),
                TransactionId::new("txn-0003").unwrap(),
            )
            .unwrap();
        drop(log);

        let reopened = LocalJsonlStreamLog::open(&path).unwrap();
        let command_filter = SubjectFilter::new("noetl.execution.command.*").unwrap();

        assert_eq!(
            reopened
                .replay_matching(
                    &tenant,
                    &namespace,
                    &stream,
                    &command_filter,
                    Some(first_command.sequence),
                )
                .unwrap(),
            vec![second_command]
        );

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_replays_retention_and_next_sequence_after_reopen() {
        let path = temp_log_path("retention");
        let (tenant, namespace, stream) = ids();
        let mut log = LocalJsonlStreamLog::open(&path).unwrap();

        log.create_stream(StreamConfig {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: stream.clone(),
            retention: RetentionPolicy::MaxRecords(1),
        })
        .unwrap();
        log.publish(
            &tenant,
            &namespace,
            &stream,
            Subject::new("noetl.event").unwrap(),
            b"first".to_vec(),
            TransactionId::new("txn-0001").unwrap(),
        )
        .unwrap();
        let retained = log
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.event").unwrap(),
                b"second".to_vec(),
                TransactionId::new("txn-0002").unwrap(),
            )
            .unwrap();
        drop(log);

        let mut reopened = LocalJsonlStreamLog::open(&path).unwrap();
        assert_eq!(
            reopened.replay(&tenant, &namespace, &stream, None).unwrap(),
            vec![retained]
        );
        let third = reopened
            .publish(
                &tenant,
                &namespace,
                &stream,
                Subject::new("noetl.event").unwrap(),
                b"third".to_vec(),
                TransactionId::new("txn-0003").unwrap(),
            )
            .unwrap();

        assert_eq!(third.sequence.value(), 3);
        assert_eq!(
            reopened.replay(&tenant, &namespace, &stream, None).unwrap(),
            vec![third]
        );

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_zero_max_record_retention_before_journal_write() {
        let path = temp_log_path("zero-retention");
        let (tenant, namespace, stream) = ids();
        let mut log = LocalJsonlStreamLog::open(&path).unwrap();

        let error = log
            .create_stream(StreamConfig {
                tenant: tenant.clone(),
                namespace: namespace.clone(),
                name: stream.clone(),
                retention: RetentionPolicy::MaxRecords(0),
            })
            .unwrap_err();

        assert!(matches!(error, EhdbError::InvalidState(_)));
        assert!(!path.exists());
        drop(log);

        let mut reopened = LocalJsonlStreamLog::open(&path).unwrap();
        reopened
            .create_stream(StreamConfig {
                tenant,
                namespace,
                name: stream,
                retention: RetentionPolicy::KeepAll,
            })
            .unwrap();

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn local_jsonl_log_rejects_corrupt_entries_on_open() {
        let path = temp_log_path("corrupt");
        fs::write(&path, b"not-json\n").unwrap();

        let error = LocalJsonlStreamLog::open(&path).unwrap_err();

        assert!(matches!(error, EhdbError::Storage(_)));

        fs::remove_file(path).unwrap();
    }
}
