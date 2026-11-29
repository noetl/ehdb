# EHDB AI Instructions

## Scope

Applies to the entire `ehdb` repository.

## Mission

EHDB is the Event Horizon Database for NoETL: an Arrow-native,
NoETL-domain storage system for operational metadata, catalog state,
event streams, RAG retrieval state, and historical analytical data.

This is not a generic database project. Favor NoETL-specific storage
semantics over broad database scope. The long-term target is to collapse
NoETL's ordinary dependence on PostgreSQL, NATS JetStream, external
object stores into EHDB-owned capabilities.

⚠ Qdrant and ClickHouse are OUT OF SCOPE (ehdb#320) — analytical views are
projections and vector retrieval is a vectorized projection over bounded
candidate sets. The core set is four engines: event log, projection, KV, object.
See docs/SCOPE.md, which is normative.

## Execution Model Boundary

Keep EHDB aligned with NoETL's execution model:

```text
gateway = gatekeeper
worker = atomic compute
playbook = ephemeral blueprint
shared cache = state vehicle
event log = source of truth
```

Do not introduce gateway-side data-touch logic, long-lived per-tenant
agent processes, or worker designs that hold slots across external
waits. EHDB service APIs own storage behavior; clients use explicit
protocols.

## Engineering Rules

- Rust-first implementation.
- Treat Arrow datatypes as native schema primitives.
- Keep catalog metadata transactional and first-class.
- Treat stream logs, durable consumers, replay cursors, and retention as
  EHDB-native design concerns.
- Treat RAG documents, chunks, embeddings, vector-index metadata, tenant
  context, and lineage as first-class NoETL storage concerns.
- Keep object data immutable by default.
- Add wiki updates with public architecture or workflow changes.
- Avoid secrets, tokens, and tenant-sensitive values in examples.
- Containerized changes must validate on local kind before GKE.

## Build placement (Mount Shasta Ranch policy, owner decision 2026-11-27)

Compile where the target is native, on our own machines, not in the cloud:

- **Linux / amd64** (release binaries, `linux/amd64` images, `.deb`): the **AMD box**,
  `ssh kadyapam@10.50.0.89` (32 cores, 60 GB RAM; checkouts in `~/projects/noetl/ai-meta/repos/*`).
- **Apple Silicon** (`aarch64-apple-darwin` binaries, `linux/arm64` images for the Mac kind
  cluster): the **Mac Studio**, always through `~/.cargo-queue` (never bypass it).
- **GitHub Actions**: lightweight checks only (fmt, clippy, tests on PRs). Do not add heavy,
  multi-arch or matrix build jobs, and do not dispatch release workflows just to see whether
  something builds.
- **Google Cloud Build / Cloud Run**: no builds or deploys without the owner's explicit OK
  (this includes `gcb-build`).
- No cross-compiling: from the Mac, build Linux artifacts on the AMD box (`--remote amd`).

How (from `noetl/ops`, i.e. `ai-meta/repos/ops`):

```bash
scripts/local-build/noetl-local-build.sh --repos server,worker,cli          # native release binaries -> ~/noetl-build/out/
scripts/local-build/noetl-local-build.sh --repos server --image             # + podman image for this host's arch
scripts/local-build/noetl-local-build.sh --repos server --image --kind-load noetl   # + load into the local kind cluster
scripts/local-build/noetl-local-build.sh --repos server,worker --remote amd # on the Mac: run the Linux build on the AMD box
```

Kind deploys keep using `automation/development/noetl.yaml` (it builds native images on each host).
Full rule: noetl/ai-meta `agents/rules/build-placement.md`.
