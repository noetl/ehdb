//! **D6 — vector / RAG** (platform docs, chunks, embeddings), RFC §0.1.
//!
//! Fixed access: **upsert**, **top-k cosine** (within a collection), **delete**.
//! Over immutable parts: an append-only log of `VectorOp` (upsert / delete);
//! a point's current embedding is the latest op for it, and a collection's live
//! point set is the fold of its ops (last-wins per `point_id`, tombstones
//! dropped). `top_k` folds a collection (an index-pruned read on `collection`)
//! and ranks by cosine similarity.
//!
//! Fixed shape: **sort key** = `op_seq`; **partition** + **index dim** =
//! `collection` (so a top-k reads exactly one collection's ops).

use std::collections::BTreeMap;
use std::sync::Arc;

use ehdb_core::Result;
use serde::{Deserialize, Serialize};

use crate::dataset::{shard_for_execution, Dataset};
use crate::engine::{L0Config, L0Engine, ReplicaTarget};
use crate::substrate::DurableSubstrate;

/// The D6 dataset id.
pub const DATASET_D6_VECTOR: &str = "d6_vector";

/// One vector upsert/delete in the op log (the D6 record schema).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorOp {
    /// Op-log position (the fixed sort key).
    pub op_seq: u64,
    /// The collection (partition + index dim).
    pub collection: String,
    /// The point id within the collection.
    pub point_id: String,
    /// The embedding (empty on `deleted`).
    pub embedding: Vec<f32>,
    /// Tombstone: `true` removes the point.
    pub deleted: bool,
}

/// **D6 vector dataset.** Sort key `op_seq`; partition + index dim `collection`.
#[derive(Debug, Clone, Copy)]
pub struct VectorDataset;

impl Dataset for VectorDataset {
    type Record = VectorOp;
    const NAME: &'static str = DATASET_D6_VECTOR;

    fn sort_key(r: &VectorOp) -> u64 {
        r.op_seq
    }
    fn partition(r: &VectorOp, shard_count: u32) -> u32 {
        shard_for_execution(&r.collection, shard_count)
    }
    fn index_key(r: &VectorOp) -> &str {
        &r.collection
    }
    fn read_partition(collection: &str, shard_count: u32) -> u32 {
        shard_for_execution(collection, shard_count)
    }

    /// D6 opts into key-level compaction on `point_id` (noetl/ehdb#391).
    ///
    /// Safe because **every** reader of this dataset folds latest-wins per point:
    /// `VectorStore::live_points` is the only read path, and `top_k` / `get_point` both
    /// go through it. Nothing reads a point's earlier embeddings, so a superseded
    /// `VectorOp` is dead weight that `live_points` pays for on every query — measured at
    /// 378x for 500 points re-embedded ten times.
    ///
    /// ⚠ Not `collection` (that is [`Self::index_key`]): compacting by collection would
    /// collapse an entire collection to a single point.
    fn supersede_key(r: &VectorOp) -> Option<&str> {
        Some(&r.point_id)
    }
}

/// One cosine-ranked hit.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorHit {
    pub point_id: String,
    pub score: f32,
    pub embedding: Vec<f32>,
}

/// Squared L2 norm of `v`, accumulated in `f64` (no `f32` overflow for finite
/// inputs; NaN/infinity propagate).
fn norm_squared_f64(v: &[f32]) -> f64 {
    v.iter().fold(0.0f64, |acc, x| {
        let x = f64::from(*x);
        acc + x * x
    })
}

/// Cosine similarity of `query` (with precomputed squared norm `query_norm_sq`,
/// see [`norm_squared_f64`]) and `candidate`.
///
/// Precedence (noetl/ehdb#459):
/// 1. lengths differ → `0.0` (D6's documented behaviour);
/// 2. any non-finite operand (NaN or infinity in either vector, i.e. a
///    non-finite dot product or squared norm) → `f32::NEG_INFINITY`, so the
///    point ranks last — even when the other side is zero-norm;
/// 3. otherwise either side zero-norm → `0.0` (D6's documented behaviour);
/// 4. otherwise the cosine, narrowed to `f32` at the end.
///
/// One pass over the pair accumulates the dot product and the candidate's
/// squared norm in `f64`, so any finite `f32` input (e.g. `[3e38, 3e38]`)
/// yields a finite score. Same semantics as the retrieval scorer from
/// noetl/ehdb#457, except zero-norm keeps D6's documented 0.0.
fn cosine(query: &[f32], query_norm_sq: f64, candidate: &[f32]) -> f32 {
    if query.len() != candidate.len() {
        return 0.0;
    }
    let (mut dot, mut cand_norm_sq) = (0.0f64, 0.0f64);
    for (q, c) in query.iter().zip(candidate.iter()) {
        let (q, c) = (f64::from(*q), f64::from(*c));
        dot += q * c;
        cand_norm_sq += c * c;
    }
    // Non-finite operands are checked before the zero-norm rule, so a zero
    // vector paired with a NaN/inf vector still ranks last.
    if !(dot.is_finite() && query_norm_sq.is_finite() && cand_norm_sq.is_finite()) {
        return f32::NEG_INFINITY;
    }
    if query_norm_sq == 0.0 || cand_norm_sq == 0.0 {
        return 0.0;
    }
    let score = dot / (query_norm_sq.sqrt() * cand_norm_sq.sqrt());
    if score.is_finite() {
        score as f32
    } else {
        f32::NEG_INFINITY
    }
}

/// `top_k` ranking: score descending by [`f32::total_cmp`] (non-finite scores
/// are `NEG_INFINITY` and sort last), then `point_id` ascending as a
/// deterministic tie-break.
fn rank_order(a: &VectorHit, b: &VectorHit) -> std::cmp::Ordering {
    b.score
        .total_cmp(&a.score)
        .then_with(|| a.point_id.cmp(&b.point_id))
}

/// **The D6 vector store** — upsert / top-k cosine / delete over the generic
/// engine.
pub struct VectorStore {
    engine: L0Engine<VectorDataset>,
}

impl VectorStore {
    /// Config default for D6 rooted at `local_root`.
    pub fn config(local_root: impl Into<std::path::PathBuf>) -> L0Config {
        L0Config::for_dataset(DATASET_D6_VECTOR, local_root)
    }

    /// Open a single-replica vector store.
    pub fn open(config: L0Config, substrate: Arc<dyn DurableSubstrate>) -> Result<Self> {
        Ok(Self {
            engine: L0Engine::open(config, substrate)?,
        })
    }
    /// Open an N-way replicated vector store.
    pub fn open_replicated(config: L0Config, replicas: Vec<ReplicaTarget>) -> Result<Self> {
        Ok(Self {
            engine: L0Engine::open_replicated(config, replicas)?,
        })
    }
    /// Cold-load a single-replica vector store.
    pub fn cold_load(config: L0Config, substrate: Arc<dyn DurableSubstrate>) -> Result<Self> {
        Ok(Self {
            engine: L0Engine::cold_load(config, substrate)?,
        })
    }
    /// Cold-load an N-way replicated vector store.
    pub fn cold_load_replicated(config: L0Config, replicas: Vec<ReplicaTarget>) -> Result<Self> {
        Ok(Self {
            engine: L0Engine::cold_load_replicated(config, replicas)?,
        })
    }

    /// **upsert** a point's embedding into a collection.
    pub fn upsert(&mut self, collection: &str, point_id: &str, embedding: Vec<f32>) -> Result<u64> {
        let op_seq = self.engine.global_sequence() + 1;
        self.engine.append_record(VectorOp {
            op_seq,
            collection: collection.to_string(),
            point_id: point_id.to_string(),
            embedding,
            deleted: false,
        })
    }

    /// **delete** a point from a collection.
    pub fn delete(&mut self, collection: &str, point_id: &str) -> Result<u64> {
        let op_seq = self.engine.global_sequence() + 1;
        self.engine.append_record(VectorOp {
            op_seq,
            collection: collection.to_string(),
            point_id: point_id.to_string(),
            embedding: Vec::new(),
            deleted: true,
        })
    }

    /// The live points of a collection (latest op per `point_id`, tombstones
    /// dropped), in point-id order.
    fn live_points(&self, collection: &str) -> Result<Vec<VectorOp>> {
        let ops = self.engine.read_index_after(collection, 0)?; // sorted by op_seq
        let mut latest: BTreeMap<String, VectorOp> = BTreeMap::new();
        for op in ops {
            latest.insert(op.point_id.clone(), op);
        }
        Ok(latest.into_values().filter(|op| !op.deleted).collect())
    }

    /// **top-k cosine** — the `k` live points in `collection` most similar to
    /// `query`, highest score first.
    pub fn top_k(&self, collection: &str, query: &[f32], k: usize) -> Result<Vec<VectorHit>> {
        let query_norm_sq = norm_squared_f64(query);
        let mut hits: Vec<VectorHit> = self
            .live_points(collection)?
            .into_iter()
            .map(|op| VectorHit {
                score: cosine(query, query_norm_sq, &op.embedding),
                point_id: op.point_id,
                embedding: op.embedding,
            })
            .collect();
        hits.sort_by(rank_order);
        hits.truncate(k);
        Ok(hits)
    }

    /// The current embedding of one point, or `None` if unset/deleted.
    pub fn get_point(&self, collection: &str, point_id: &str) -> Result<Option<Vec<f32>>> {
        Ok(self
            .live_points(collection)?
            .into_iter()
            .find(|op| op.point_id == point_id)
            .map(|op| op.embedding))
    }

    /// Flush all sealed parts to the durable replicas.
    pub fn flush_and_wait(&mut self) -> Result<()> {
        self.engine.flush_and_wait_uploads()
    }
    /// Run background merge/compaction over the vector log.
    pub fn run_pending_merges(&mut self) -> Result<usize> {
        self.engine.run_pending_merges()
    }
    /// The underlying generic engine.
    pub fn engine(&self) -> &L0Engine<VectorDataset> {
        &self.engine
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cmp::Ordering;

    fn hit(point_id: &str, score: f32) -> VectorHit {
        VectorHit {
            point_id: point_id.to_string(),
            score,
            embedding: Vec::new(),
        }
    }

    /// noetl/ehdb#459: the comparator itself breaks equal scores by `point_id`
    /// ascending, independent of input order (`live_points` already yields
    /// point-id order and `sort_by` is stable, so the integration test alone
    /// could not catch a missing tie-break).
    #[test]
    fn rank_order_breaks_ties_by_point_id_regardless_of_input_order() {
        let (a, b) = (hit("a", 0.5), hit("b", 0.5));
        assert_eq!(rank_order(&b, &a), Ordering::Greater);
        assert_eq!(rank_order(&a, &b), Ordering::Less);
        assert_eq!(rank_order(&a, &a), Ordering::Equal);

        let mut hits = [
            hit("d", f32::NEG_INFINITY),
            hit("c", 0.5),
            hit("b", 0.9),
            hit("a", 0.5),
            hit("0", f32::NEG_INFINITY),
        ];
        hits.sort_by(rank_order);
        let ids: Vec<&str> = hits.iter().map(|h| h.point_id.as_str()).collect();
        assert_eq!(ids, ["b", "a", "c", "0", "d"]);
    }

    #[test]
    fn cosine_preserves_documented_semantics() {
        let q = [3e38f32, 3e38];
        let qn = norm_squared_f64(&q);
        let s = cosine(&q, qn, &[3e38, 3e38]);
        assert!(
            s.is_finite() && (s - 1.0).abs() < 1e-6,
            "huge finite -> {s}"
        );
        assert_eq!(cosine(&q, qn, &[1.0]), 0.0, "length mismatch");
        assert_eq!(cosine(&q, qn, &[0.0, 0.0]), 0.0, "zero-norm candidate");
        assert_eq!(
            cosine(&[0.0, 0.0], 0.0, &[1.0, 1.0]),
            0.0,
            "zero-norm query"
        );
        assert_eq!(cosine(&q, qn, &[f32::NAN, 1.0]), f32::NEG_INFINITY);
        assert_eq!(cosine(&q, qn, &[f32::INFINITY, 1.0]), f32::NEG_INFINITY);
        let nan_q = [f32::NAN, 1.0];
        let nan_qn = norm_squared_f64(&nan_q);
        assert_eq!(cosine(&nan_q, nan_qn, &[1.0, 1.0]), f32::NEG_INFINITY);
    }

    /// Codex round-2 P2: a non-finite operand ranks last even when the other
    /// side is zero-norm, in both operand orders; finite zero-norm stays 0.0.
    #[test]
    fn cosine_non_finite_beats_zero_norm_in_both_orders() {
        let zero = [0.0f32, 0.0];
        let zn = norm_squared_f64(&zero);
        assert_eq!(zn, 0.0);
        for bad in [
            [f32::NAN, 0.0],
            [f32::INFINITY, 0.0],
            [f32::NEG_INFINITY, 0.0],
        ] {
            assert_eq!(
                cosine(&zero, zn, &bad),
                f32::NEG_INFINITY,
                "zero query vs {bad:?}"
            );
            let bn = norm_squared_f64(&bad);
            assert_eq!(
                cosine(&bad, bn, &zero),
                f32::NEG_INFINITY,
                "{bad:?} query vs zero"
            );
        }
        assert_eq!(cosine(&zero, zn, &zero), 0.0, "zero vs zero");
        assert_eq!(cosine(&zero, zn, &[1.0, -2.0]), 0.0, "zero vs finite");
        let fin = [1.0f32, -2.0];
        assert_eq!(
            cosine(&fin, norm_squared_f64(&fin), &zero),
            0.0,
            "finite vs zero"
        );
        // Length mismatch still wins over non-finite (documented 0.0).
        assert_eq!(cosine(&zero, zn, &[f32::NAN]), 0.0, "length mismatch");
    }
}
