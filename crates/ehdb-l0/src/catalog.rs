//! The **ClickHouse-MergeTree-style meta-catalog** (RFC §2.5) — the "table
//! format over object storage" VictoriaMetrics' engine lacks.
//!
//! Because noetl's datasets are predefined (RFC §0.1), the catalog is
//! purpose-built and **fixed per dataset**: no DDL, no discovered schema, no
//! cost-based planner. Two small structures, both cached in RAM and themselves
//! durable objects in the object store:
//!
//! 1. [`Manifest`] — one [`PartMeta`] row per immutable part: where it is
//!    (`replicas` / `local_path`), its partition, its `[min_sequence,
//!    max_sequence]` sort-key range (ClickHouse MinMax skip index), and its
//!    record count + byte size. The Iceberg-manifest / ClickHouse `system.parts`
//!    analog — the pointer catalog VM does not provide. Versioned so readers see
//!    a consistent snapshot.
//! 2. [`SparseIndex`] — one [`GranuleMark`] per **granule** (block of frames)
//!    over the dataset's fixed sort key → the granule's byte offset (its "mark",
//!    ClickHouse `primary.idx` + `.mrk`). Lets a lookup binary-search to the
//!    granule containing the target sequence and ranged-GET only that block.
//!
//! For D1 the fixed sort key is `global_sequence` and the fixed partition is
//! `shard_for(execution_id)`; these structures are **generated for D1**, not
//! discovered at runtime.

use serde::{Deserialize, Serialize};

use crate::bloom::Bloom;

/// One durable copy of an immutable part — **the N-way replication unit**
/// (L0.6). Names *which* substrate replica holds the copy and *where* (its key).
/// Because parts are immutable, every replica is byte-identical and replicas
/// never conflict, so replication is a plain write-once N-way copy (HDFS /
/// block-replication model) with **no consensus / no Raft**.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
// ⚠ `deny_unknown_fields` was REMOVED here deliberately, and removing it is a
// migration step in its own right (multi-region spec M1, Release A).
//
// Manifests persist as JSON and are read back by whatever binary is running.
// With `deny_unknown_fields`, a binary that predates a new field **errors** on
// a manifest a newer binary wrote — and because this type is nested inside
// `PartMeta` inside `Manifest`, that error fails the *whole manifest parse*, so
// the node cannot open the dataset at all. On a tier serving `primary` that is
// not a degraded read, it is an outage.
//
// M1 adds a `locality` field here. Tolerating unknown fields must therefore
// ship and be DEPLOYED EVERYWHERE before anything writes one. Same expand-first
// sequence, and same reasoning, as `EventRecord` in `dataset.rs`.
//
// ⚠ Tolerance is not laxity: `replica` and `key` remain required, and
// `tests/manifest_forward_compat.rs` carries a negative control proving a
// manifest missing `replica` is still refused.
pub struct ReplicaLocation {
    /// The id of the durable-substrate replica holding this copy (e.g.
    /// `replica-0`). A read resolves this to the substrate handle and, on
    /// failure, falls back to the next replica in the part's list.
    pub replica: String,
    /// The substrate key of the copy within that replica (deterministic from the
    /// part id, so all replicas of a part share the same key — but each lives on
    /// a *different* substrate).
    pub key: String,
}

/// One entry in a part's [`SparseIndex`]: the start of a granule (a block of
/// consecutive frames) — the granule's first sort-key value and the byte offset
/// (the "mark") of that frame's magic within the part.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GranuleMark {
    /// The sort-key value (`global_sequence` for D1) of the first record in this
    /// granule.
    pub first_sequence: u64,
    /// Byte offset of that first record's frame within the part — the mark a
    /// ranged GET seeks to.
    pub byte_offset: u64,
    /// Number of records in this granule (the last granule may be short).
    pub record_count: u32,
}

/// A part's sparse primary index over the fixed sort key. `marks` is ascending
/// by `first_sequence`; a lookup binary-searches it to the granule that may
/// contain the target, then the reader ranged-GETs from that mark.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SparseIndex {
    /// Target records per granule (the last granule may hold fewer). One index
    /// entry per granule keeps the index `O(records / granule_size)`.
    pub granule_size: u32,
    /// One mark per granule, ascending by `first_sequence`.
    pub marks: Vec<GranuleMark>,
}

impl SparseIndex {
    /// Byte offset to begin a ranged read for a lookup targeting `target_seq`
    /// (inclusive). Returns the mark of the **last granule whose
    /// `first_sequence <= target_seq`** — the granule that may contain
    /// `target_seq` (the preceding granules are entirely below it and are
    /// skipped). If `target_seq` precedes the first granule, returns `0` (read
    /// from the start). If the index is empty, returns `0`.
    ///
    /// This is the ClickHouse primary-index binary search: `O(log granules)`, no
    /// scan. The caller reads from the returned offset to the part's end and
    /// filters the (few) records below `target_seq` out of the first granule.
    pub fn locate(&self, target_seq: u64) -> u64 {
        if self.marks.is_empty() {
            return 0;
        }
        // Binary search for the rightmost mark with first_sequence <= target_seq.
        let mut lo = 0usize;
        let mut hi = self.marks.len(); // exclusive
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.marks[mid].first_sequence <= target_seq {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 {
            // target precedes the first granule → read from the start.
            0
        } else {
            self.marks[lo - 1].byte_offset
        }
    }
}

/// One immutable part's metadata — a row in the [`Manifest`]. A part is
/// **durable** once it has at least one entry in [`replicas`](Self::replicas);
/// before the async replicator lands it is local-only (`local_path` set,
/// `replicas` empty), served from the hot tier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartMeta {
    /// Deterministic part id: `shard-<partition>-seq-<min>-<max>`. Stable from
    /// content, so a re-write lands the same substrate key (idempotent).
    pub part_id: String,
    /// The partition this part belongs to (D1: `shard_for(execution_id)`).
    pub partition: u32,
    /// Lowest sort-key value in the part (D1: min `global_sequence`).
    pub min_sequence: u64,
    /// Highest sort-key value in the part (D1: max `global_sequence`) — the
    /// MinMax skip index used for range pruning.
    pub max_sequence: u64,
    /// Number of records in the part.
    pub record_count: u64,
    /// On-disk byte size of the part (frame bytes).
    pub byte_size: u64,
    /// **The N-way replication list (L0.6).** One [`ReplicaLocation`] per durable
    /// copy — noetl writes each immutable part write-once to N substrate replicas
    /// and records where every copy lives here. Because parts are **immutable**,
    /// replicas never conflict, so this is a plain N-way copy (HDFS /
    /// block-replication) with **no consensus / no Raft**. Empty while the part
    /// is local-only (not yet replicated). A read tries the replicas in order and
    /// falls back to the next on failure (`replica-0` dead ⇒ serve from
    /// `replica-1`).
    pub replicas: Vec<ReplicaLocation>,
    /// Local hot-tier file path while the part is resident on this node
    /// (`None` on a cold-loaded node). Reads prefer this (no substrate I/O).
    pub local_path: Option<String>,
    /// The part's sparse primary index (granule marks).
    pub sparse_index: SparseIndex,
    /// **L0.2 fixed inverted index:** a bloom over this part's `execution_id`s.
    /// A per-execution lookup skips the whole part when the bloom says the
    /// execution is definitely absent — the primary pruning mechanism when
    /// everything lives in one partition (`shard_count == 1`, the prod default),
    /// where the MinMax/partition prune does nothing. `None` on an
    /// L0.1-generated manifest (no bloom → the part is scanned, never wrongly
    /// skipped). NOT a general index — only the fixed D1 dim (RFC §2.6).
    #[serde(default)]
    pub execution_bloom: Option<Bloom>,
    /// Per-granule blooms over `execution_id`, parallel to
    /// `sparse_index.marks`. Lets a read narrow the ranged block to the
    /// contiguous granule span that can hold the execution. Empty on an
    /// L0.1-generated manifest (no granule pruning → the whole
    /// sparse-index-derived block is read).
    #[serde(default)]
    pub granule_blooms: Vec<Bloom>,
}

impl PartMeta {
    /// Whether this part's `[min, max]` sort-key range can contain any record
    /// strictly greater than `after_seq` — the MinMax skip-index prune. `false`
    /// means the whole part is below the cursor and is skipped with zero I/O.
    pub fn overlaps_after(&self, after_seq: u64) -> bool {
        self.max_sequence > after_seq
    }

    /// Whether the part is durable (has at least one substrate replica).
    pub fn is_durable(&self) -> bool {
        !self.replicas.is_empty()
    }

    /// The primary (first) replica location, if any — the replica a read tries
    /// first (it falls back to the rest in order on failure).
    pub fn primary_replica(&self) -> Option<&ReplicaLocation> {
        self.replicas.first()
    }

    /// The number of durable copies (replication factor achieved for this part).
    pub fn replica_count(&self) -> usize {
        self.replicas.len()
    }

    /// Whether this part **may** contain `execution_id` per its bloom. `true`
    /// when no bloom is present (an L0.1 manifest — never wrongly skip). A
    /// `false` is definitive (zero false negatives), so the read path can skip
    /// the part with zero I/O.
    pub fn execution_maybe_present(&self, execution_id: &str) -> bool {
        match &self.execution_bloom {
            Some(bloom) => bloom.maybe_contains(execution_id),
            None => true,
        }
    }

    /// The contiguous granule index span `[lo, hi)` that may hold `execution_id`,
    /// starting no earlier than `from_granule` (the sparse-index start). Uses the
    /// per-granule blooms to trim leading/trailing granules the execution is
    /// absent from. Returns the full `[from_granule, marks.len())` when granule
    /// blooms are absent. `None` means no granule in range can hold it.
    pub fn granule_span_for(
        &self,
        execution_id: &str,
        from_granule: usize,
    ) -> Option<(usize, usize)> {
        let n = self.sparse_index.marks.len();
        if from_granule >= n {
            return None;
        }
        if self.granule_blooms.len() != n {
            // No (or mismatched) granule blooms → read the whole tail.
            return Some((from_granule, n));
        }
        let mut lo = None;
        let mut hi = from_granule;
        for g in from_granule..n {
            if self.granule_blooms[g].maybe_contains(execution_id) {
                if lo.is_none() {
                    lo = Some(g);
                }
                hi = g + 1;
            }
        }
        lo.map(|lo| (lo, hi))
    }

    /// The byte offset of granule `g`'s mark.
    pub fn granule_offset(&self, g: usize) -> u64 {
        self.sparse_index.marks[g].byte_offset
    }
}

/// The per-dataset manifest: the list of parts that exist and where. Versioned
/// (a new version on each seal/upload) so a reader sees a consistent snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// The dataset this manifest catalogs (e.g. `d1_event_log`).
    pub dataset: String,
    /// Monotonic manifest version, bumped on each mutation.
    pub version: u64,
    /// One row per immutable part, insertion-ordered.
    pub parts: Vec<PartMeta>,
    /// **L0.5 retention floor:** the highest sort-key value dropped by
    /// retention. Every sequence `<= reclaimed_through` is gone (its whole part
    /// was dropped); a read below it simply finds nothing, never an error. `0`
    /// (the default, and any L0.1–L0.3 manifest) means nothing reclaimed.
    #[serde(default)]
    pub reclaimed_through: u64,
}

/// Two parts of one partition whose sort-key ranges intersect; see
/// [`Manifest::overlapping_parts`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartOverlap {
    pub partition: u32,
    pub earlier_part_id: String,
    pub later_part_id: String,
    /// The shared sort-key range, inclusive.
    pub overlap_min: u64,
    pub overlap_max: u64,
}

impl Manifest {
    /// A fresh, empty manifest for `dataset`.
    pub fn empty(dataset: impl Into<String>) -> Self {
        Self {
            dataset: dataset.into(),
            version: 0,
            parts: Vec::new(),
            reclaimed_through: 0,
        }
    }

    /// Add a part row and bump the version.
    pub fn push_part(&mut self, part: PartMeta) {
        self.parts.push(part);
        self.version += 1;
    }

    /// **Manifest prune** (RFC §2.5 step 1): the parts of `partition` whose
    /// sort-key range can hold a record after `after_seq`. Parts in other
    /// partitions and parts entirely at/below `after_seq` are skipped here —
    /// **before any part I/O** — so a lookup never touches a non-matching part.
    pub fn prune(&self, partition: u32, after_seq: u64) -> Vec<&PartMeta> {
        let mut hits: Vec<&PartMeta> = self
            .parts
            .iter()
            .filter(|p| p.partition == partition && p.overlaps_after(after_seq))
            .collect();
        // Serve parts in sort-key order.
        hits.sort_by_key(|p| p.min_sequence);
        hits
    }

    /// All parts of `partition`, sorted by sort key — used by cold-load full
    /// replay (no cursor).
    pub fn parts_in_partition(&self, partition: u32) -> Vec<&PartMeta> {
        let mut hits: Vec<&PartMeta> = self
            .parts
            .iter()
            .filter(|p| p.partition == partition)
            .collect();
        hits.sort_by_key(|p| p.min_sequence);
        hits
    }

    /// Pairs of parts in the same partition whose sort-key ranges overlap
    /// (noetl/ehdb#426, noetl/ai-meta#520). Report only: nothing is refused or
    /// repaired here.
    ///
    /// The engine assumes parts in a partition do not overlap. The early break
    /// in `read_partition_after_limited` and `Coverage::superseded` both rely
    /// on ascending, disjoint ranges, so an overlap can make a bounded read stop
    /// before a record it should have returned. Prod's embedded `d1_event_log`
    /// held three such parts on 2026-11-04 until retention dropped them, and
    /// nothing reported them. This is the read the operator, a gauge or a test
    /// can use to see one. It is O(n log n + k), where n is the number of parts
    /// and k is the number of overlapping pairs (which may be quadratic), and
    /// does no part I/O.
    ///
    /// Each overlap is reported once as `(earlier, later)` by `min_sequence`.
    /// When one part spans several others, each of those pairs is reported.
    pub fn overlapping_parts(&self) -> Vec<PartOverlap> {
        let mut by_partition: std::collections::BTreeMap<u32, Vec<&PartMeta>> =
            std::collections::BTreeMap::new();
        for part in &self.parts {
            by_partition.entry(part.partition).or_default().push(part);
        }
        let mut overlaps = Vec::new();
        for (partition, mut parts) in by_partition {
            parts.sort_by_key(|p| (p.min_sequence, p.max_sequence));
            for (i, earlier) in parts.iter().enumerate() {
                for later in &parts[i + 1..] {
                    // Sorted by min: once a later part starts past `earlier`'s
                    // max, no further part can overlap it.
                    if later.min_sequence > earlier.max_sequence {
                        break;
                    }
                    overlaps.push(PartOverlap {
                        partition,
                        earlier_part_id: earlier.part_id.clone(),
                        later_part_id: later.part_id.clone(),
                        overlap_min: later.min_sequence,
                        overlap_max: later.max_sequence.min(earlier.max_sequence),
                    });
                }
            }
        }
        overlaps
    }

    /// The **durable view** written to the substrate: only parts that are
    /// durable (`is_durable()` — at least one replica; a cold-load must never
    /// point at a part that isn't replicated yet), with `local_path` cleared (it
    /// is meaningless on another node).
    pub fn durable_view(&self) -> Manifest {
        Manifest {
            dataset: self.dataset.clone(),
            version: self.version,
            parts: self
                .parts
                .iter()
                .filter(|p| p.is_durable())
                .map(|p| PartMeta {
                    local_path: None,
                    ..p.clone()
                })
                .collect(),
            reclaimed_through: self.reclaimed_through,
        }
    }

    /// Highest sort-key value across all parts (0 if empty) — the global
    /// sequence tip a cold-loaded node resumes from.
    pub fn max_sequence(&self) -> u64 {
        self.parts.iter().map(|p| p.max_sequence).max().unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn idx(marks: &[(u64, u64)], gsize: u32) -> SparseIndex {
        SparseIndex {
            granule_size: gsize,
            marks: marks
                .iter()
                .map(|&(first_sequence, byte_offset)| GranuleMark {
                    first_sequence,
                    byte_offset,
                    record_count: gsize,
                })
                .collect(),
        }
    }

    #[test]
    fn locate_binary_searches_to_containing_granule() {
        // Granules starting at seq 1, 9, 17, 25 at byte offsets 0, 400, 800, 1200.
        let index = idx(&[(1, 0), (9, 400), (17, 800), (25, 1200)], 8);
        // target within the first granule
        assert_eq!(index.locate(1), 0);
        assert_eq!(index.locate(5), 0);
        // target at a granule boundary → that granule
        assert_eq!(index.locate(9), 400);
        // target inside the third granule
        assert_eq!(index.locate(20), 800);
        // target beyond the last mark → the last granule (may contain it)
        assert_eq!(index.locate(999), 1200);
        // target below the first granule → start
        assert_eq!(index.locate(0), 0);
    }

    #[test]
    fn locate_empty_index_is_zero() {
        assert_eq!(idx(&[], 8).locate(42), 0);
    }

    #[test]
    fn prune_skips_other_partitions_and_below_cursor() {
        let mut m = Manifest::empty("d1_event_log");
        let mk = |part_id: &str, partition, min_sequence, max_sequence| PartMeta {
            part_id: part_id.to_string(),
            partition,
            min_sequence,
            max_sequence,
            record_count: (max_sequence - min_sequence + 1),
            byte_size: 100,
            replicas: vec![ReplicaLocation {
                replica: "replica-0".into(),
                key: format!("parts/{part_id}"),
            }],
            local_path: None,
            sparse_index: idx(&[(min_sequence, 0)], 8),
            execution_bloom: None,
            granule_blooms: Vec::new(),
        };
        m.push_part(mk("p0a", 0, 1, 10));
        m.push_part(mk("p0b", 0, 11, 20));
        m.push_part(mk("p1a", 1, 3, 15));

        // partition 0, after seq 12 → only p0b (p0a is entirely <= 12; p1a is
        // another partition).
        let hits = m.prune(0, 12);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].part_id, "p0b");

        // partition 1 lookup never touches partition 0's parts.
        let hits = m.prune(1, 0);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].part_id, "p1a");
    }

    #[test]
    fn overlapping_parts_reports_only_same_partition_intersections() {
        let mk = |part_id: &str, partition, min_sequence, max_sequence| PartMeta {
            part_id: part_id.to_string(),
            partition,
            min_sequence,
            max_sequence,
            record_count: (max_sequence - min_sequence + 1),
            byte_size: 100,
            replicas: Vec::new(),
            local_path: None,
            sparse_index: idx(&[(min_sequence, 0)], 8),
            execution_bloom: None,
            granule_blooms: Vec::new(),
        };

        let mut clean = Manifest::empty("d1_event_log");
        clean.push_part(mk("p0a", 0, 1, 10));
        clean.push_part(mk("p0b", 0, 11, 20));
        // Same range in another partition is not an overlap.
        clean.push_part(mk("p1a", 1, 1, 20));
        assert!(clean.overlapping_parts().is_empty());

        let mut bad = Manifest::empty("d1_event_log");
        // Insertion order is not sort order; the report must not depend on it.
        bad.push_part(mk("big", 0, 5, 30));
        bad.push_part(mk("a", 0, 1, 10));
        bad.push_part(mk("b", 0, 11, 20));
        bad.push_part(mk("c", 0, 31, 40));
        bad.push_part(mk("touch", 0, 40, 45));
        let overlaps = bad.overlapping_parts();
        let pairs: Vec<(&str, &str, u64, u64)> = overlaps
            .iter()
            .map(|o| {
                (
                    o.earlier_part_id.as_str(),
                    o.later_part_id.as_str(),
                    o.overlap_min,
                    o.overlap_max,
                )
            })
            .collect();
        assert_eq!(
            pairs,
            vec![
                ("a", "big", 5, 10),
                ("big", "b", 11, 20),
                ("c", "touch", 40, 40),
            ]
        );
        assert!(overlaps.iter().all(|o| o.partition == 0));
    }

    #[test]
    fn durable_view_drops_local_only_parts() {
        let mut m = Manifest::empty("d1_event_log");
        m.push_part(PartMeta {
            part_id: "uploaded".into(),
            partition: 0,
            min_sequence: 1,
            max_sequence: 5,
            record_count: 5,
            byte_size: 50,
            replicas: vec![ReplicaLocation {
                replica: "replica-0".into(),
                key: "parts/uploaded".into(),
            }],
            local_path: Some("/local/uploaded".into()),
            sparse_index: idx(&[(1, 0)], 8),
            execution_bloom: None,
            granule_blooms: Vec::new(),
        });
        m.push_part(PartMeta {
            part_id: "local_only".into(),
            partition: 0,
            min_sequence: 6,
            max_sequence: 9,
            record_count: 4,
            byte_size: 40,
            replicas: Vec::new(),
            local_path: Some("/local/local_only".into()),
            sparse_index: idx(&[(6, 0)], 8),
            execution_bloom: None,
            granule_blooms: Vec::new(),
        });
        let durable = m.durable_view();
        assert_eq!(durable.parts.len(), 1);
        assert_eq!(durable.parts[0].part_id, "uploaded");
        assert!(durable.parts[0].local_path.is_none());
    }
}
