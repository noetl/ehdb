//! Cross-path scoring parity between the retrieval engine
//! (`ehdb_retrieval::InMemoryRetrievalCatalog::search_similar`) and the reference
//! vector projection (`ehdb_reference::LocalReferenceVectorDriver::query`).
//!
//! Shadow / cutover parity (noetl/ehdb#457) requires both paths to rank the same
//! candidates identically.  Huge finite embeddings such as `[3e38, 3e38]` are
//! accepted by both; an `f32` scorer overflows them to `inf / inf = NaN`, and a
//! descending `total_cmp` sort then ranks that NaN *ahead* of every finite score.
//! Both paths now score in `f64` through the shared `ehdb_retrieval::cosine_similarity`.

use ehdb_core::{ChunkId, DocumentId, EmbeddingModelId, NamespaceName, TenantId, TransactionId};
use ehdb_reference::{
    LocalReferenceVectorDriver, VectorDriver, VectorQueryRequest, VectorUpsertRequest,
};
use ehdb_retrieval::{
    InMemoryRetrievalCatalog, RegisterChunk, RegisterDocument, RegisterEmbedding, VectorSearch,
};

const MODEL: &str = "model-parity";
const COLLECTION: &str = "parity-collection";

/// Shared fixtures: one huge-magnitude vector plus ordinary ones.
fn fixtures() -> Vec<(&'static str, Vec<f32>)> {
    vec![
        ("chunk-huge", vec![3.0e38, 3.0e38]),
        ("chunk-near", vec![1.0, 0.9]),
        ("chunk-skew", vec![1.0, 0.0]),
        ("chunk-opposite", vec![-1.0, -2.0]),
    ]
}

fn retrieval_catalog() -> InMemoryRetrievalCatalog {
    let tenant = TenantId::new("tenant-parity").unwrap();
    let namespace = NamespaceName::new("knowledge").unwrap();
    let model = EmbeddingModelId::new(MODEL).unwrap();
    let mut catalog = InMemoryRetrievalCatalog::default();
    let document = catalog
        .register_document(RegisterDocument {
            id: DocumentId::new("doc-parity").unwrap(),
            tenant,
            namespace,
            source_uri: "artifact://parity/source.md".to_string(),
            content_type: "text/markdown".to_string(),
            transaction_id: TransactionId::new("txn-doc").unwrap(),
        })
        .unwrap();
    for (ordinal, (id, vector)) in fixtures().into_iter().enumerate() {
        let chunk = catalog
            .register_chunk(RegisterChunk {
                id: ChunkId::new(id).unwrap(),
                document_id: document.id.clone(),
                ordinal: ordinal as u32,
                text: format!("parity chunk {id}"),
                checksum: format!("sha256-{id}"),
                transaction_id: TransactionId::new(format!("txn-chunk-{id}")).unwrap(),
            })
            .unwrap();
        catalog
            .register_embedding(RegisterEmbedding {
                chunk_id: chunk.id,
                model_id: model.clone(),
                dimensions: vector.len(),
                vector,
                transaction_id: TransactionId::new(format!("txn-embedding-{id}")).unwrap(),
            })
            .unwrap();
    }
    catalog
}

fn retrieval_ranking(catalog: &InMemoryRetrievalCatalog, query: &[f32]) -> Vec<(String, f32)> {
    catalog
        .search_similar(VectorSearch {
            tenant: TenantId::new("tenant-parity").unwrap(),
            namespace: NamespaceName::new("knowledge").unwrap(),
            model_id: EmbeddingModelId::new(MODEL).unwrap(),
            query: query.to_vec(),
            limit: 10,
        })
        .unwrap()
        .into_iter()
        .map(|hit| (hit.chunk.id.to_string(), hit.score))
        .collect()
}

struct ReferenceFixture {
    driver: LocalReferenceVectorDriver,
    dir: std::path::PathBuf,
}

impl Drop for ReferenceFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn reference_fixture() -> ReferenceFixture {
    let dir = std::env::temp_dir().join(format!(
        "ehdb-vector-retrieval-parity-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let driver = LocalReferenceVectorDriver::new(dir.join("index.jsonl"), "noetl", "default");
    for (n, (id, vector)) in fixtures().into_iter().enumerate() {
        driver
            .upsert(&VectorUpsertRequest {
                collection: COLLECTION.to_string(),
                point_id: id.to_string(),
                model_id: MODEL.to_string(),
                vector,
                payload: None,
                transaction_id: format!("txn-{n}"),
            })
            .unwrap();
    }
    ReferenceFixture { driver, dir }
}

fn reference_ranking(driver: &LocalReferenceVectorDriver, query: &[f32]) -> Vec<(String, f32)> {
    driver
        .query(&VectorQueryRequest {
            collection: COLLECTION.to_string(),
            model_id: MODEL.to_string(),
            query: query.to_vec(),
            top_k: 10,
        })
        .unwrap()
        .hits
        .into_iter()
        .map(|hit| (hit.point_id, hit.score))
        .collect()
}

fn ids(ranking: &[(String, f32)]) -> Vec<&str> {
    ranking.iter().map(|(id, _)| id.as_str()).collect()
}

fn assert_finite_and_descending(path: &str, ranking: &[(String, f32)]) {
    for (id, score) in ranking {
        assert!(score.is_finite(), "{path}: {id} scored {score}");
    }
    for pair in ranking.windows(2) {
        assert!(
            pair[0].1 >= pair[1].1,
            "{path}: {} ({}) ranked ahead of {} ({})",
            pair[0].0,
            pair[0].1,
            pair[1].0,
            pair[1].1
        );
    }
}

#[test]
fn huge_embeddings_rank_identically_in_retrieval_and_reference_vector_projection() {
    let catalog = retrieval_catalog();
    let reference = reference_fixture();

    // A huge query: every candidate norm/dot product overflows `f32`.
    // A normal query: only the huge candidate overflows `f32`.
    let cases: [(&[f32], [&str; 4]); 2] = [
        (
            &[3.0e38, 3.0e38],
            ["chunk-huge", "chunk-near", "chunk-skew", "chunk-opposite"],
        ),
        (
            &[1.0, 0.5],
            ["chunk-near", "chunk-huge", "chunk-skew", "chunk-opposite"],
        ),
    ];

    for (query, expected) in cases {
        let retrieval = retrieval_ranking(&catalog, query);
        let projection = reference_ranking(&reference.driver, query);

        assert_eq!(ids(&retrieval), expected, "retrieval order for {query:?}");
        assert_eq!(ids(&projection), expected, "reference order for {query:?}");
        assert_finite_and_descending("retrieval", &retrieval);
        assert_finite_and_descending("reference", &projection);
        // Shared scorer: the scores are bit-identical, not merely close.
        assert_eq!(retrieval, projection, "scores diverge for {query:?}");

        let huge = projection
            .iter()
            .find(|(id, _)| id == "chunk-huge")
            .map(|(_, score)| *score)
            .unwrap();
        assert!(huge.is_finite() && huge > 0.9, "huge score {huge}");
    }
}
