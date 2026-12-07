//! Flight SQL projection-tier read surface — the external EHDB driver MVP.
//!
//! This module exposes NoETL's **projection read-model** tier (the
//! execution-state view) to applications *outside* the platform over the
//! standard **Arrow Flight SQL** wire protocol. It is the first slice of the
//! [external EHDB driver RFC](https://github.com/noetl/ehdb/wiki/RFC-External-EHDB-Driver).
//!
//! Load-bearing properties, all structural (not post-hoc):
//!
//! - **Read-only.** The surface reaches the projection tier only through the
//!   [`crate::flight_sql::ProjectionReadModel`] seam, whose sole method is a
//!   bounded read. The write half of [`ehdb_reference::ProjectionDriver`] is
//!   unreachable from here.
//! - **Committed / materialized only.**
//!   [`crate::flight_sql::ProjectionReadModel::list_executions`]
//!   returns the folded, materialized execution-state read-model — never
//!   in-flight or dirty state.
//! - **Secret-free.** The Arrow schema is a fixed set of projected,
//!   non-payload columns ([`crate::flight_sql::executions_schema`]). `result` / `error` /
//!   `context` / `workload` bodies are never selectable.
//! - **Bounded.** Every query is clamped to [`crate::flight_sql::MAX_LIMIT`] rows server-side.
//! - **Scoped-token auth.** Token verification is delegated to a
//!   [`crate::flight_sql::ReadTokenVerifier`] the deploying role supplies (resolved from the
//!   keychain / secret manager) — no token value lives in this crate.
//!
//! The projection read is served **on top of** the #178 worker-side read
//! contract: [`crate::flight_sql::ProjectionDriverReadModel`] adapts any
//! [`ehdb_reference::ProjectionDriver`]
//! (the same trait the `/api/ehdb/tiers/{tier}` handler resolves) into the
//! read-only seam, so this surface reuses that read path rather than forking
//! it. When the #178 worker-side handler lands, the deploying role can supply
//! a [`crate::flight_sql::ProjectionReadModel`] backed by that handler with no change here.

// gRPC handlers return `Result<_, tonic::Status>`; `Status` is ~176 bytes, so
// `result_large_err` fires on every Flight method. Boxing the standard gRPC
// error type would fight the tonic API for no benefit — allow it module-wide.
#![allow(clippy::result_large_err)]

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};

use arrow_array::{BooleanArray, Int64Array, RecordBatch, StringArray, UInt64Array};
use arrow_flight::{
    encode::FlightDataEncoderBuilder,
    sql::{
        server::FlightSqlService, CommandStatementQuery, ProstMessageExt, SqlInfo,
        TicketStatementQuery,
    },
    FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse, Ticket,
};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use ehdb_core::{EhdbError, Result};
use ehdb_reference::{ExecutionStateView, ProjectionDriver};
use futures_util::{stream, task::AtomicWaker, Stream, TryStreamExt};
use prost::Message;
use sqlparser::ast::{
    BinaryOperator, Expr, GroupByExpr, ObjectName, Query, Select, SelectItem, SetExpr, Statement,
    TableFactor, Value,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tonic::{Request, Response, Status, Streaming};

/// The single virtual table the MVP exposes: the execution-state read-model.
pub const EXECUTIONS_TABLE: &str = "executions";

/// Default row cap when the query omits `LIMIT`.
pub const DEFAULT_LIMIT: usize = 100;

/// Hard server-side row cap. Every query is clamped to this, matching the
/// #178 read contract (`limit ≤ 1000`).
pub const MAX_LIMIT: usize = 1000;

// ---------------------------------------------------------------------------
// Read-only projection seam (the #178 read contract)
// ---------------------------------------------------------------------------

/// The read-only projection-tier seam the Flight SQL surface depends on.
///
/// This is deliberately narrower than [`ProjectionDriver`]: it exposes **only**
/// a bounded list read, so the external surface can never materialize / write
/// through it. The deploying role supplies an implementation — the MVP wraps a
/// [`ProjectionDriver`] via [`ProjectionDriverReadModel`]; once the #178
/// worker-side `tiers/{tier}` handler lands, a handler-backed implementation
/// slots in with no change to this module.
pub trait ProjectionReadModel: Send + Sync + 'static {
    /// Bounded, ordered list of execution-state read-model rows (committed /
    /// materialized only).
    fn list_executions(&self, limit: usize) -> Result<Vec<ExecutionStateView>>;
}

/// Adapts any [`ProjectionDriver`] into the read-only [`ProjectionReadModel`]
/// seam. Only the driver's read method is reachable through this adapter, so
/// the Flight SQL surface is read-only by construction.
pub struct ProjectionDriverReadModel<D>
where
    D: ProjectionDriver + Send + Sync + 'static,
{
    driver: D,
}

impl<D> ProjectionDriverReadModel<D>
where
    D: ProjectionDriver + Send + Sync + 'static,
{
    pub fn new(driver: D) -> Self {
        Self { driver }
    }
}

impl<D> ProjectionReadModel for ProjectionDriverReadModel<D>
where
    D: ProjectionDriver + Send + Sync + 'static,
{
    fn list_executions(&self, limit: usize) -> Result<Vec<ExecutionStateView>> {
        Ok(self.driver.list_executions(limit)?.states)
    }
}

// ---------------------------------------------------------------------------
// Scoped read-only token auth seam
// ---------------------------------------------------------------------------

/// Verifies a presented bearer token is a valid **scoped read-only** external
/// token. The implementation lives in the deploying role and resolves the
/// expected secret from the keychain / secret manager — no token value is ever
/// stored in this crate or surfaced in a response.
pub trait ReadTokenVerifier: Send + Sync + 'static {
    /// Return `true` iff the presented token grants read access.
    fn verify(&self, presented_token: &str) -> bool;
}

/// A verifier that accepts everything — valid **only** for loopback local
/// harnesses / tests, mirroring `FlightAuthPolicy::DisabledForLocalReference`.
/// Never use off loopback.
pub struct AllowAllForLocalReference;

impl ReadTokenVerifier for AllowAllForLocalReference {
    fn verify(&self, _presented_token: &str) -> bool {
        true
    }
}

// ---------------------------------------------------------------------------
// Arrow schema for the `executions` virtual table (secret-free columns)
// ---------------------------------------------------------------------------

/// The fixed, secret-free Arrow schema for the `executions` table. Every
/// column is a projected read-model field; no payload body is present.
pub fn executions_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("execution_id", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("current_node", DataType::Utf8, true),
        Field::new("event_count", DataType::UInt64, false),
        Field::new("first_global_sequence", DataType::UInt64, false),
        Field::new("last_global_sequence", DataType::UInt64, false),
        Field::new("last_event_id", DataType::Int64, false),
        Field::new("terminal", DataType::Boolean, false),
        Field::new("terminal_event_type", DataType::Utf8, true),
    ]))
}

/// The ordered column names of [`executions_schema`].
fn executions_columns() -> Vec<String> {
    executions_schema()
        .fields()
        .iter()
        .map(|f| f.name().to_string())
        .collect()
}

// ---------------------------------------------------------------------------
// Bounded read-only SQL → projection plan
// ---------------------------------------------------------------------------

/// A validated, bounded read query over the `executions` table. Produced by
/// [`plan_projection_sql`]; the only shape the MVP accepts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionQuery {
    /// Resolved output columns, in order (from `*` or an explicit list). Every
    /// name is a column of [`executions_schema`].
    pub columns: Vec<String>,
    /// Optional `status = '…'` equality filter (case-insensitive compare).
    pub status_filter: Option<String>,
    /// Optional `execution_id = '…'` equality filter.
    pub execution_id_filter: Option<String>,
    /// Row cap, already clamped to [`MAX_LIMIT`].
    pub limit: usize,
}

fn ident_lower(name: &ObjectName) -> String {
    name.0
        .iter()
        .map(|i| i.value.to_ascii_lowercase())
        .collect::<Vec<_>>()
        .join(".")
}

/// Parse and validate a bounded read-only `SELECT` over the `executions`
/// table. Rejects everything else (writes, DDL, joins, subqueries, unknown
/// columns, non-equality filters) with a caller-facing reason string.
pub fn plan_projection_sql(sql: &str) -> std::result::Result<ProjectionQuery, String> {
    let statements = Parser::parse_sql(&GenericDialect {}, sql)
        .map_err(|err| format!("failed to parse SQL: {err}"))?;
    if statements.len() != 1 {
        return Err("exactly one statement is allowed".to_string());
    }
    let query = match &statements[0] {
        Statement::Query(query) => query.as_ref(),
        _ => return Err("only read-only SELECT statements are allowed".to_string()),
    };
    plan_query(query)
}

fn plan_query(query: &Query) -> std::result::Result<ProjectionQuery, String> {
    if query.with.is_some() {
        return Err("common table expressions (WITH) are not supported".to_string());
    }
    if query.order_by.is_some() {
        return Err(
            "ORDER BY is not supported (results are ordered by first_global_sequence)".to_string(),
        );
    }
    let select = match query.body.as_ref() {
        SetExpr::Select(select) => select.as_ref(),
        _ => return Err("only a plain SELECT body is supported".to_string()),
    };
    let columns = plan_projection_columns(select)?;
    let (status_filter, execution_id_filter) = plan_selection(select)?;
    let limit = plan_limit(query)?;
    Ok(ProjectionQuery {
        columns,
        status_filter,
        execution_id_filter,
        limit,
    })
}

fn plan_projection_columns(select: &Select) -> std::result::Result<Vec<String>, String> {
    if select.distinct.is_some() {
        return Err("SELECT DISTINCT is not supported".to_string());
    }
    match &select.group_by {
        GroupByExpr::Expressions(exprs, _) if exprs.is_empty() => {}
        _ => return Err("GROUP BY is not supported".to_string()),
    }
    if select.having.is_some() {
        return Err("HAVING is not supported".to_string());
    }
    // FROM must be exactly the `executions` table, no joins.
    if select.from.len() != 1 {
        return Err("exactly one table (executions) may be queried".to_string());
    }
    let twj = &select.from[0];
    if !twj.joins.is_empty() {
        return Err("joins are not supported".to_string());
    }
    match &twj.relation {
        TableFactor::Table { name, .. } => {
            let table = ident_lower(name);
            if table != EXECUTIONS_TABLE {
                return Err(format!(
                    "unknown table '{table}'; only '{EXECUTIONS_TABLE}' is available"
                ));
            }
        }
        _ => return Err("only a plain table reference is supported".to_string()),
    }

    let known = executions_columns();
    let mut resolved = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::Wildcard(_) => resolved.extend(known.iter().cloned()),
            SelectItem::UnnamedExpr(Expr::Identifier(ident)) => {
                let col = ident.value.to_ascii_lowercase();
                if !known.contains(&col) {
                    return Err(format!("unknown column '{col}'"));
                }
                resolved.push(col);
            }
            _ => {
                return Err(
                    "only '*' or bare column names are supported in the select list".to_string(),
                )
            }
        }
    }
    if resolved.is_empty() {
        return Err("empty projection".to_string());
    }
    Ok(resolved)
}

fn plan_selection(
    select: &Select,
) -> std::result::Result<(Option<String>, Option<String>), String> {
    let mut status_filter = None;
    let mut execution_id_filter = None;
    if let Some(expr) = &select.selection {
        for eq in flatten_and(expr) {
            let (col, value) = parse_equality(eq)?;
            match col.as_str() {
                "status" => status_filter = Some(value),
                "execution_id" => execution_id_filter = Some(value),
                other => {
                    return Err(format!(
                        "WHERE only supports 'status' or 'execution_id' equality, not '{other}'"
                    ))
                }
            }
        }
    }
    Ok((status_filter, execution_id_filter))
}

/// Flatten an `AND` tree into its leaf predicates. A non-`AND` expression is a
/// single-element list.
fn flatten_and(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            let mut out = flatten_and(left);
            out.extend(flatten_and(right));
            out
        }
        Expr::Nested(inner) => flatten_and(inner),
        other => vec![other],
    }
}

/// Parse a `<column> = '<string-literal>'` equality; the only WHERE shape
/// allowed.
fn parse_equality(expr: &Expr) -> std::result::Result<(String, String), String> {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            let col = match left.as_ref() {
                Expr::Identifier(ident) => ident.value.to_ascii_lowercase(),
                _ => return Err("WHERE left-hand side must be a column name".to_string()),
            };
            let value = match right.as_ref() {
                Expr::Value(Value::SingleQuotedString(s)) => s.clone(),
                _ => return Err("WHERE right-hand side must be a string literal".to_string()),
            };
            Ok((col, value))
        }
        _ => Err("WHERE only supports equality predicates".to_string()),
    }
}

fn plan_limit(query: &Query) -> std::result::Result<usize, String> {
    match &query.limit {
        None => Ok(DEFAULT_LIMIT),
        Some(Expr::Value(Value::Number(n, _))) => {
            let requested: usize = n
                .parse()
                .map_err(|_| format!("invalid LIMIT value '{n}'"))?;
            Ok(requested.min(MAX_LIMIT))
        }
        Some(_) => Err("LIMIT must be an integer literal".to_string()),
    }
}

// ---------------------------------------------------------------------------
// Execute a plan → Arrow RecordBatch
// ---------------------------------------------------------------------------

/// Run a validated [`ProjectionQuery`] against the read model and return the
/// projected Arrow batch. Filters are applied over the bounded list read.
pub fn execute_projection_query(
    model: &dyn ProjectionReadModel,
    query: &ProjectionQuery,
) -> Result<RecordBatch> {
    let states = model.list_executions(query.limit.min(MAX_LIMIT))?;
    let filtered: Vec<&ExecutionStateView> = states
        .iter()
        .filter(|s| {
            query
                .status_filter
                .as_ref()
                .is_none_or(|want| s.status.eq_ignore_ascii_case(want))
                && query
                    .execution_id_filter
                    .as_ref()
                    .is_none_or(|want| &s.execution_id == want)
        })
        .take(query.limit)
        .collect();
    let full = full_executions_batch(&filtered)?;
    let indices = column_indices(&query.columns)?;
    full.project(&indices).map_err(arrow_to_ehdb)
}

fn arrow_to_ehdb(err: ArrowError) -> EhdbError {
    EhdbError::Storage(format!("arrow encode error: {err}"))
}

/// Build the full 9-column `executions` batch from the folded state rows.
fn full_executions_batch(states: &[&ExecutionStateView]) -> Result<RecordBatch> {
    let execution_id = StringArray::from(
        states
            .iter()
            .map(|s| s.execution_id.as_str())
            .collect::<Vec<_>>(),
    );
    let status = StringArray::from(states.iter().map(|s| s.status.as_str()).collect::<Vec<_>>());
    let current_node = StringArray::from(
        states
            .iter()
            .map(|s| s.current_node.as_deref())
            .collect::<Vec<Option<&str>>>(),
    );
    let event_count = UInt64Array::from(
        states
            .iter()
            .map(|s| s.event_count as u64)
            .collect::<Vec<_>>(),
    );
    let first_global_sequence = UInt64Array::from(
        states
            .iter()
            .map(|s| s.first_global_sequence)
            .collect::<Vec<_>>(),
    );
    let last_global_sequence = UInt64Array::from(
        states
            .iter()
            .map(|s| s.last_global_sequence)
            .collect::<Vec<_>>(),
    );
    let last_event_id =
        Int64Array::from(states.iter().map(|s| s.last_event_id).collect::<Vec<_>>());
    let terminal = BooleanArray::from(states.iter().map(|s| s.terminal).collect::<Vec<_>>());
    let terminal_event_type = StringArray::from(
        states
            .iter()
            .map(|s| s.terminal_event_type.as_deref())
            .collect::<Vec<Option<&str>>>(),
    );

    RecordBatch::try_new(
        executions_schema(),
        vec![
            Arc::new(execution_id),
            Arc::new(status),
            Arc::new(current_node),
            Arc::new(event_count),
            Arc::new(first_global_sequence),
            Arc::new(last_global_sequence),
            Arc::new(last_event_id),
            Arc::new(terminal),
            Arc::new(terminal_event_type),
        ],
    )
    .map_err(arrow_to_ehdb)
}

/// Map requested column names to their positions in [`executions_schema`].
fn column_indices(columns: &[String]) -> Result<Vec<usize>> {
    let known = executions_columns();
    columns
        .iter()
        .map(|c| {
            known
                .iter()
                .position(|k| k == c)
                .ok_or_else(|| EhdbError::InvalidState(format!("unknown column '{c}'")))
        })
        .collect()
}

/// The Arrow schema a planned query returns (its projected columns).
pub fn query_result_schema(query: &ProjectionQuery) -> Result<SchemaRef> {
    let indices = column_indices(&query.columns)?;
    let projected = executions_schema()
        .project(&indices)
        .map_err(arrow_to_ehdb)?;
    Ok(Arc::new(projected))
}

// ---------------------------------------------------------------------------
// Flight SQL service
// ---------------------------------------------------------------------------

/// The Flight SQL service serving the projection tier read-only.
pub struct FlightSqlProjectionService {
    model: Arc<dyn ProjectionReadModel>,
    verifier: Arc<dyn ReadTokenVerifier>,
    require_auth: bool,
    stream_controls: Arc<FlightSqlStreamControls>,
}

impl FlightSqlProjectionService {
    /// Build a service that requires a valid scoped read token on every call
    /// (the external deployment shape).
    pub fn new(model: Arc<dyn ProjectionReadModel>, verifier: Arc<dyn ReadTokenVerifier>) -> Self {
        Self {
            model,
            verifier,
            require_auth: true,
            stream_controls: Arc::new(
                FlightSqlStreamControls::new(FlightSqlServeLimits::default()),
            ),
        }
    }

    /// Build a service with auth disabled — valid **only** for loopback local
    /// harnesses / tests.
    pub fn new_local_reference(model: Arc<dyn ProjectionReadModel>) -> Self {
        Self {
            model,
            verifier: Arc::new(AllowAllForLocalReference),
            require_auth: false,
            stream_controls: Arc::new(
                FlightSqlStreamControls::new(FlightSqlServeLimits::default()),
            ),
        }
    }

    fn with_serve_limits(mut self, limits: FlightSqlServeLimits) -> Self {
        self.stream_controls = Arc::new(FlightSqlStreamControls::new(limits));
        self
    }

    fn authorize(
        &self,
        metadata: &tonic::metadata::MetadataMap,
    ) -> std::result::Result<(), Status> {
        if !self.require_auth {
            return Ok(());
        }
        let header = metadata
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| Status::unauthenticated("missing authorization header"))?;
        let token = header
            .strip_prefix("Bearer ")
            .or_else(|| header.strip_prefix("bearer "))
            .unwrap_or(header)
            .trim();
        if token.is_empty() || !self.verifier.verify(token) {
            return Err(Status::unauthenticated("invalid or unauthorized token"));
        }
        Ok(())
    }
}

/// A `TicketStatementQuery` carries the SQL text as its opaque handle so
/// `do_get_statement` can re-plan the same query the `get_flight_info` call
/// validated.
fn statement_ticket(sql: &str) -> Ticket {
    let ticket = TicketStatementQuery {
        statement_handle: sql.as_bytes().to_vec().into(),
    };
    Ticket {
        ticket: ticket.as_any().encode_to_vec().into(),
    }
}

fn plan_and_schema(sql: &str) -> std::result::Result<(ProjectionQuery, SchemaRef), Status> {
    let query = plan_projection_sql(sql).map_err(Status::invalid_argument)?;
    let schema = query_result_schema(&query).map_err(|e| Status::internal(e.to_string()))?;
    Ok((query, schema))
}

type FlightDataStream =
    Pin<Box<dyn Stream<Item = std::result::Result<arrow_flight::FlightData, Status>> + Send>>;

struct FlightSqlStreamControls {
    semaphore: Arc<Semaphore>,
    request_timeout: Option<std::time::Duration>,
}

impl FlightSqlStreamControls {
    fn new(limits: FlightSqlServeLimits) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(
                limits.max_concurrent_requests_per_connection,
            )),
            request_timeout: limits.request_timeout,
        }
    }

    fn deadline(&self) -> Option<Instant> {
        self.request_timeout.map(|timeout| Instant::now() + timeout)
    }

    async fn acquire(
        &self,
        deadline: Option<Instant>,
    ) -> std::result::Result<OwnedSemaphorePermit, Status> {
        let acquire = Arc::clone(&self.semaphore).acquire_owned();
        let permit = match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, acquire)
                .await
                .map_err(|_| stream_deadline_exceeded())?,
            None => acquire.await,
        };
        permit.map_err(|_| Status::unavailable("Flight SQL stream limiter is closed"))
    }
}

fn stream_deadline_exceeded() -> Status {
    Status::deadline_exceeded("Flight SQL response stream exceeded its deadline")
}

/// Owns a stream's concurrency permit. The deadline task only retains a weak
/// reference, so dropping the response stream releases the permit immediately.
struct FlightSqlStreamLifetime {
    permit: Mutex<Option<OwnedSemaphorePermit>>,
    expired: std::sync::atomic::AtomicBool,
    waker: AtomicWaker,
}

impl FlightSqlStreamLifetime {
    fn new(permit: OwnedSemaphorePermit) -> Self {
        Self {
            permit: Mutex::new(Some(permit)),
            expired: std::sync::atomic::AtomicBool::new(false),
            waker: AtomicWaker::new(),
        }
    }

    fn release(&self) {
        self.permit
            .lock()
            .expect("Flight SQL stream permit mutex poisoned")
            .take();
    }

    fn expire(&self) {
        self.expired
            .store(true, std::sync::atomic::Ordering::Release);
        self.waker.wake();
    }

    fn is_expired(&self) -> bool {
        self.expired.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// Keeps the concurrency permit for the complete lazy response lifetime. The
/// deadline task marks the stream expired and wakes it, but only polling or
/// dropping the stream releases the permit. This is important under HTTP/2
/// backpressure, where Hyper may not poll a stalled application stream.
struct LimitedFlightDataStream {
    inner: Option<FlightDataStream>,
    lifetime: Arc<FlightSqlStreamLifetime>,
    deadline: Option<Instant>,
    deadline_task: Option<tokio::task::JoinHandle<()>>,
    terminated: bool,
}

impl LimitedFlightDataStream {
    fn new(
        inner: FlightDataStream,
        permit: OwnedSemaphorePermit,
        deadline: Option<Instant>,
    ) -> Self {
        let lifetime = Arc::new(FlightSqlStreamLifetime::new(permit));
        let deadline_task = deadline.map(|deadline| {
            let lifetime = Arc::downgrade(&lifetime);
            tokio::spawn(async move {
                tokio::time::sleep_until(deadline).await;
                expire_stream(lifetime);
            })
        });
        Self {
            inner: Some(inner),
            lifetime,
            deadline,
            deadline_task,
            terminated: false,
        }
    }

    fn finish(&mut self) {
        self.inner.take();
        self.lifetime.release();
        if let Some(task) = self.deadline_task.take() {
            task.abort();
        }
        self.terminated = true;
    }
}

fn expire_stream(lifetime: Weak<FlightSqlStreamLifetime>) {
    if let Some(lifetime) = lifetime.upgrade() {
        lifetime.expire();
    }
}

impl Stream for LimitedFlightDataStream {
    type Item = std::result::Result<arrow_flight::FlightData, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.terminated {
            return Poll::Ready(None);
        }

        self.lifetime.waker.register(cx.waker());
        let deadline_elapsed = self
            .deadline
            .is_some_and(|deadline| deadline <= Instant::now());
        if deadline_elapsed {
            self.lifetime.expire();
        }
        if self.lifetime.is_expired() {
            self.finish();
            return Poll::Ready(Some(Err(stream_deadline_exceeded())));
        }

        let poll = self
            .inner
            .as_mut()
            .expect("active Flight SQL stream must have an inner stream")
            .as_mut()
            .poll_next(cx);
        if self.lifetime.is_expired() {
            self.finish();
            return Poll::Ready(Some(Err(stream_deadline_exceeded())));
        }
        if matches!(poll, Poll::Ready(None)) {
            self.finish();
        }
        poll
    }
}

impl Drop for LimitedFlightDataStream {
    fn drop(&mut self) {
        self.finish();
    }
}

async fn execute_projection_query_bounded(
    model: Arc<dyn ProjectionReadModel>,
    query: ProjectionQuery,
    permit: OwnedSemaphorePermit,
    deadline: Option<Instant>,
) -> std::result::Result<(RecordBatch, OwnedSemaphorePermit), Status> {
    // ProjectionReadModel is intentionally synchronous. Keep its storage I/O
    // off the async executor and move the permit into the blocking task so a
    // timed-out read still consumes concurrency until the read actually ends.
    let read = tokio::task::spawn_blocking(move || {
        let result = execute_projection_query(model.as_ref(), &query);
        (result, permit)
    });
    let joined = match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, read)
            .await
            .map_err(|_| stream_deadline_exceeded())?,
        None => read.await,
    }
    .map_err(|error| Status::internal(format!("projection read task failed: {error}")))?;
    let (batch, permit) = joined;
    let batch = batch.map_err(|error| Status::internal(error.to_string()))?;
    Ok((batch, permit))
}

#[tonic::async_trait]
impl FlightSqlService for FlightSqlProjectionService {
    type FlightService = FlightSqlProjectionService;

    async fn do_handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> std::result::Result<
        Response<
            Pin<Box<dyn Stream<Item = std::result::Result<HandshakeResponse, Status>> + Send>>,
        >,
        Status,
    > {
        // The MVP authenticates per-call via the Authorization header (the
        // shape pyarrow.flight / ADBC send). A handshake is not required; we
        // accept an empty one so clients that open one don't fail.
        let output = stream::empty();
        Ok(Response::new(Box::pin(output)))
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<FlightInfo>, Status> {
        self.authorize(request.metadata())?;
        let sql = query.query;
        let (_, schema) = plan_and_schema(&sql)?;

        let ticket = statement_ticket(&sql);
        let endpoint = FlightEndpoint::new().with_ticket(ticket);
        let info = FlightInfo::new()
            .try_with_schema(schema.as_ref())
            .map_err(|e| Status::internal(format!("encode schema: {e}")))?
            .with_endpoint(endpoint)
            .with_descriptor(request.into_inner());
        Ok(Response::new(info))
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> std::result::Result<Response<FlightDataStream>, Status> {
        let controls = Arc::clone(&self.stream_controls);
        let deadline = controls.deadline();
        self.authorize(request.metadata())?;
        let sql = String::from_utf8(ticket.statement_handle.to_vec())
            .map_err(|_| Status::invalid_argument("statement handle is not valid UTF-8"))?;
        let (query, schema) = plan_and_schema(&sql)?;
        let permit = controls.acquire(deadline).await?;
        let (batch, permit) =
            execute_projection_query_bounded(Arc::clone(&self.model), query, permit, deadline)
                .await?;

        let batches = vec![Ok(batch)];
        let stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(stream::iter(batches))
            .map_err(Status::from);
        let stream = Box::pin(stream) as FlightDataStream;
        Ok(Response::new(
            Box::pin(LimitedFlightDataStream::new(stream, permit, deadline)) as FlightDataStream,
        ))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

/// Transport limits for [`serve_with_limits`] (noetl/ehdb#426).
///
/// The defaults match the Arrow Flight scan server
/// ([`crate::LocalArrowFlightServerConfig`]): 16 MiB messages each way and 64
/// concurrent requests. The concurrency cap is applied to handler futures and
/// HTTP/2 streams per connection, and to active `DoGet` response streams
/// service-wide; the row cap ([`MAX_LIMIT`]) bounds the work any single request
/// can do.
///
/// A `DoGet` permit is retained until its response stream is finished or
/// dropped. A deadline marks a stalled stream expired so its next poll returns
/// `DEADLINE_EXCEEDED`, but does not recycle the permit while transport
/// backpressure prevents that poll. Consequently stalled responsive peers stay
/// bounded by both the per-connection HTTP/2 cap and the service-wide permit
/// cap. HTTP/2 and TCP keepalives make dead peers tear down at the transport,
/// which drops their streams and returns the permits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlightSqlServeLimits {
    pub max_decoding_message_size: usize,
    pub max_encoding_message_size: usize,
    pub max_concurrent_requests_per_connection: usize,
    /// Total request and response-stream deadline. `None` leaves requests and
    /// streams unbounded in time.
    pub request_timeout: Option<std::time::Duration>,
}

const FLIGHT_SQL_HTTP2_KEEPALIVE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);
const FLIGHT_SQL_HTTP2_KEEPALIVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const FLIGHT_SQL_TCP_KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(30);

impl Default for FlightSqlServeLimits {
    fn default() -> Self {
        Self {
            max_decoding_message_size: crate::DEFAULT_FLIGHT_MAX_MESSAGE_SIZE,
            max_encoding_message_size: crate::DEFAULT_FLIGHT_MAX_MESSAGE_SIZE,
            max_concurrent_requests_per_connection: crate::DEFAULT_FLIGHT_MAX_CONCURRENT_REQUESTS,
            request_timeout: Some(std::time::Duration::from_secs(60)),
        }
    }
}

impl FlightSqlServeLimits {
    pub fn validate(&self) -> Result<()> {
        if self.max_decoding_message_size == 0 {
            return Err(EhdbError::InvalidState(
                "Flight SQL max decoding message size must be greater than zero".to_string(),
            ));
        }
        if self.max_encoding_message_size == 0 {
            return Err(EhdbError::InvalidState(
                "Flight SQL max encoding message size must be greater than zero".to_string(),
            ));
        }
        if self.max_concurrent_requests_per_connection == 0 {
            return Err(EhdbError::InvalidState(
                "Flight SQL max concurrent requests must be greater than zero".to_string(),
            ));
        }
        if u32::try_from(self.max_concurrent_requests_per_connection).is_err() {
            return Err(EhdbError::InvalidState(
                "Flight SQL max concurrent requests must fit the HTTP/2 u32 limit".to_string(),
            ));
        }
        if self.request_timeout == Some(std::time::Duration::ZERO) {
            return Err(EhdbError::InvalidState(
                "Flight SQL request timeout must be greater than zero".to_string(),
            ));
        }
        Ok(())
    }
}

/// Refuse to expose an unauthenticated service off loopback (noetl/ehdb#426).
///
/// Mirrors [`crate::LocalArrowFlightServerConfig::validate`]: a service built
/// with [`FlightSqlProjectionService::new_local_reference`] accepts every
/// caller, so it may only listen where only this host can reach it.
pub fn check_bind(service: &FlightSqlProjectionService, addr: SocketAddr) -> Result<()> {
    if !service.require_auth && !addr.ip().is_loopback() {
        return Err(EhdbError::InvalidState(format!(
            "unauthenticated Flight SQL service must bind to loopback, not {addr}"
        )));
    }
    Ok(())
}

/// Serve a [`FlightSqlProjectionService`] on `addr` until `shutdown` resolves,
/// with the default [`FlightSqlServeLimits`].
///
/// The service is wrapped in the standard `FlightServiceServer` (a
/// [`FlightSqlService`] is a `FlightService` via arrow-flight's blanket impl),
/// so any Flight SQL client (`pyarrow.flight`, ADBC, the Flight SQL JDBC
/// driver) can connect. Keeping the gRPC serving here means the deploying role
/// (the worker endpoint) needs no direct tonic / arrow-flight dependency.
///
/// ⚠ Since noetl/ehdb#426 this refuses (before binding) an unauthenticated
/// service on a non-loopback address, and applies message-size, concurrency and
/// timeout limits that were previously tonic's defaults (4 MiB decode, no
/// concurrency cap, no deadline).
pub async fn serve<F>(
    service: FlightSqlProjectionService,
    addr: SocketAddr,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send,
{
    serve_with_limits(service, addr, FlightSqlServeLimits::default(), shutdown).await
}

/// [`serve`] with explicit [`FlightSqlServeLimits`].
pub async fn serve_with_limits<F>(
    service: FlightSqlProjectionService,
    addr: SocketAddr,
    limits: FlightSqlServeLimits,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send,
{
    limits.validate()?;
    check_bind(&service, addr)?;

    let service = service.with_serve_limits(limits);
    let (_, incoming) = bind_flight_sql_transport(addr).await?;
    serve_configured_with_incoming(service, limits, incoming, shutdown).await
}

async fn bind_flight_sql_transport(
    addr: SocketAddr,
) -> Result<(SocketAddr, tonic::transport::server::TcpIncoming)> {
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|err| EhdbError::Storage(format!("bind Flight SQL projection service: {err}")))?;
    let local_addr = listener.local_addr().map_err(|err| {
        EhdbError::Storage(format!("read Flight SQL projection service address: {err}"))
    })?;
    let incoming = tonic::transport::server::TcpIncoming::from_listener(
        listener,
        true,
        Some(FLIGHT_SQL_TCP_KEEPALIVE),
    )
    .map_err(|err| {
        EhdbError::Storage(format!(
            "create Flight SQL projection service transport: {err}"
        ))
    })?;
    Ok((local_addr, incoming))
}

fn flight_sql_transport_builder(limits: FlightSqlServeLimits) -> tonic::transport::Server {
    let max_concurrent_streams = u32::try_from(limits.max_concurrent_requests_per_connection)
        .expect("validated Flight SQL HTTP/2 stream limit must fit u32");
    let mut builder = tonic::transport::Server::builder()
        .concurrency_limit_per_connection(limits.max_concurrent_requests_per_connection)
        .max_concurrent_streams(max_concurrent_streams)
        .http2_keepalive_interval(Some(FLIGHT_SQL_HTTP2_KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(FLIGHT_SQL_HTTP2_KEEPALIVE_TIMEOUT))
        .tcp_keepalive(Some(FLIGHT_SQL_TCP_KEEPALIVE));
    if let Some(timeout) = limits.request_timeout {
        builder = builder.timeout(timeout);
    }
    builder
}

async fn serve_configured_with_incoming<F>(
    service: FlightSqlProjectionService,
    limits: FlightSqlServeLimits,
    incoming: tonic::transport::server::TcpIncoming,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send,
{
    use arrow_flight::flight_service_server::FlightServiceServer;

    let flight = FlightServiceServer::new(service)
        .max_decoding_message_size(limits.max_decoding_message_size)
        .max_encoding_message_size(limits.max_encoding_message_size);
    flight_sql_transport_builder(limits)
        .add_service(flight)
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
        .map_err(|err| EhdbError::Storage(format!("serve Flight SQL projection service: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;

    struct FakeModel {
        rows: Vec<ExecutionStateView>,
    }

    impl ProjectionReadModel for FakeModel {
        fn list_executions(&self, limit: usize) -> Result<Vec<ExecutionStateView>> {
            Ok(self.rows.iter().take(limit).cloned().collect())
        }
    }

    fn row(execution_id: &str, status: &str, terminal: bool) -> ExecutionStateView {
        ExecutionStateView {
            execution_id: execution_id.to_string(),
            status: status.to_string(),
            current_node: Some("start".to_string()),
            event_count: 3,
            first_global_sequence: 1,
            last_global_sequence: 3,
            last_event_id: 42,
            terminal,
            terminal_event_type: if terminal {
                Some("playbook.completed".to_string())
            } else {
                None
            },
        }
    }

    struct DenyAll;

    impl ReadTokenVerifier for DenyAll {
        fn verify(&self, _presented_token: &str) -> bool {
            false
        }
    }

    fn empty_model() -> Arc<dyn ProjectionReadModel> {
        Arc::new(FakeModel { rows: Vec::new() })
    }

    fn statement(sql: &str) -> TicketStatementQuery {
        TicketStatementQuery {
            statement_handle: sql.as_bytes().to_vec().into(),
        }
    }

    fn stream_limits(
        max_concurrent_streams: usize,
        request_timeout: Option<std::time::Duration>,
    ) -> FlightSqlServeLimits {
        FlightSqlServeLimits {
            max_concurrent_requests_per_connection: max_concurrent_streams,
            request_timeout,
            ..FlightSqlServeLimits::default()
        }
    }

    #[test]
    fn unauthenticated_service_must_bind_loopback() {
        let open = FlightSqlProjectionService::new_local_reference(empty_model());
        assert!(check_bind(&open, "127.0.0.1:0".parse().unwrap()).is_ok());
        assert!(check_bind(&open, "[::1]:0".parse().unwrap()).is_ok());
        assert!(matches!(
            check_bind(&open, "0.0.0.0:0".parse().unwrap()),
            Err(EhdbError::InvalidState(_))
        ));
        assert!(matches!(
            check_bind(&open, "10.0.0.5:9000".parse().unwrap()),
            Err(EhdbError::InvalidState(_))
        ));

        let authed = FlightSqlProjectionService::new(empty_model(), Arc::new(DenyAll));
        assert!(check_bind(&authed, "0.0.0.0:0".parse().unwrap()).is_ok());
    }

    #[tokio::test]
    async fn serve_refuses_an_open_service_off_loopback_before_binding() {
        let open = FlightSqlProjectionService::new_local_reference(empty_model());
        let err = serve(open, "0.0.0.0:0".parse().unwrap(), async {})
            .await
            .unwrap_err();
        assert!(matches!(err, EhdbError::InvalidState(_)), "{err:?}");
    }

    #[test]
    fn serve_limits_validate() {
        let defaults = FlightSqlServeLimits::default();
        defaults.validate().unwrap();
        assert_eq!(
            defaults.max_decoding_message_size,
            crate::DEFAULT_FLIGHT_MAX_MESSAGE_SIZE
        );
        for bad in [
            FlightSqlServeLimits {
                max_decoding_message_size: 0,
                ..defaults
            },
            FlightSqlServeLimits {
                max_encoding_message_size: 0,
                ..defaults
            },
            FlightSqlServeLimits {
                max_concurrent_requests_per_connection: 0,
                ..defaults
            },
            FlightSqlServeLimits {
                request_timeout: Some(std::time::Duration::ZERO),
                ..defaults
            },
        ] {
            assert!(matches!(bad.validate(), Err(EhdbError::InvalidState(_))));
        }
    }

    #[tokio::test]
    async fn do_get_holds_concurrency_permit_until_response_stream_ends_or_drops() {
        let service = FlightSqlProjectionService::new_local_reference(empty_model())
            .with_serve_limits(stream_limits(1, None));
        let semaphore = Arc::clone(&service.stream_controls.semaphore);
        let first = service
            .do_get_statement(
                statement("SELECT * FROM executions"),
                Request::new(Ticket::default()),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(semaphore.available_permits(), 0);

        let second = service.do_get_statement(
            statement("SELECT * FROM executions"),
            Request::new(Ticket::default()),
        );
        tokio::pin!(second);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(25), second.as_mut())
                .await
                .is_err(),
            "a second DoGet must wait while the first response stream is alive"
        );

        drop(first);
        let second_response =
            tokio::time::timeout(std::time::Duration::from_secs(1), second.as_mut())
                .await
                .expect("second DoGet should acquire the released permit")
                .expect("second DoGet should succeed");
        let mut second_stream = second_response.into_inner();
        while let Some(item) = second_stream.next().await {
            item.expect("second response stream should encode successfully");
        }
        assert_eq!(semaphore.available_permits(), 1);
    }

    #[tokio::test]
    async fn expired_response_stream_holds_its_permit_until_polled() {
        let timeout = std::time::Duration::from_millis(40);
        let service = FlightSqlProjectionService::new_local_reference(empty_model())
            .with_serve_limits(stream_limits(1, Some(timeout)));
        let semaphore = Arc::clone(&service.stream_controls.semaphore);
        let mut response_stream = service
            .do_get_statement(
                statement("SELECT * FROM executions"),
                Request::new(Ticket::default()),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(semaphore.available_permits(), 0);

        // A deadline may mark and wake a stalled stream, but must not recycle
        // its capacity before the transport polls or drops the stream.
        tokio::time::sleep(timeout + std::time::Duration::from_millis(40)).await;
        assert_eq!(semaphore.available_permits(), 0);
        let error = response_stream
            .next()
            .await
            .expect("timed-out stream should report an error")
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(semaphore.available_permits(), 1);
        assert!(response_stream.next().await.is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transport_stalled_client_retains_capacity_until_stream_drop() {
        use arrow_flight::flight_service_client::FlightServiceClient;

        // Many rows of 8 KiB each: about 8 MiB in total, so the encoder emits
        // several FlightData messages. A single message could be pulled
        // whole into the transport buffer, which ends the application stream
        // and returns the permit before any backpressure is reached.
        const ROW_BYTES: usize = 8 * 1024;
        const ROWS: usize = 1000;
        const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);
        const OPERATION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

        let model: Arc<dyn ProjectionReadModel> = Arc::new(FakeModel {
            rows: (0..ROWS)
                .map(|i| {
                    row(
                        &format!("{i:06}{}", "x".repeat(ROW_BYTES)),
                        "RUNNING",
                        false,
                    )
                })
                .collect(),
        });
        let limits = stream_limits(1, Some(REQUEST_TIMEOUT));
        let service =
            FlightSqlProjectionService::new_local_reference(model).with_serve_limits(limits);
        let semaphore = Arc::clone(&service.stream_controls.semaphore);
        let (addr, incoming) = bind_flight_sql_transport("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(serve_configured_with_incoming(
            service,
            limits,
            incoming,
            async move {
                let _ = shutdown_rx.await;
            },
        ));

        let channel = tokio::time::timeout(
            OPERATION_TIMEOUT,
            tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .initial_stream_window_size(Some(1024))
                .initial_connection_window_size(Some(1024))
                .connect(),
        )
        .await
        .expect("client connection should not stall")
        .expect("client should connect to the loopback Flight SQL server");
        let mut client = FlightServiceClient::new(channel);
        let ticket = statement_ticket("SELECT execution_id FROM executions LIMIT 1000");
        let first_response = tokio::time::timeout(OPERATION_TIMEOUT, client.do_get(ticket.clone()))
            .await
            .expect("first DoGet should return response headers")
            .expect("first DoGet should succeed");
        let first_stream = first_response.into_inner();
        assert_eq!(semaphore.available_permits(), 0);

        // Do not poll the response. Its multi-message response exceeds the tiny
        // client flow-control window, so Hyper cannot finish the application
        // stream. Expiry must not return the permit in that state.
        tokio::time::sleep(REQUEST_TIMEOUT + std::time::Duration::from_millis(200)).await;
        assert_eq!(semaphore.available_permits(), 0);
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(300),
                client.do_get(ticket.clone()),
            )
            .await
            .is_err(),
            "the HTTP/2 stream cap must hold a further request behind the stalled stream"
        );
        assert_eq!(
            semaphore.available_permits(),
            0,
            "the expired stalled stream must still consume service-wide capacity"
        );

        drop(first_stream);
        let returned_permit =
            tokio::time::timeout(OPERATION_TIMEOUT, Arc::clone(&semaphore).acquire_owned())
                .await
                .expect("dropping the client stream should return capacity")
                .expect("stream semaphore should remain open");
        drop(returned_permit);

        let recovered = tokio::time::timeout(OPERATION_TIMEOUT, client.do_get(ticket))
            .await
            .expect("a new DoGet should proceed after the stalled stream is dropped")
            .expect("the recovered DoGet should succeed");
        drop(recovered);

        shutdown_tx.send(()).unwrap();
        tokio::time::timeout(OPERATION_TIMEOUT, server)
            .await
            .expect("Flight SQL server should shut down")
            .expect("Flight SQL server task should not panic")
            .expect("Flight SQL server should exit cleanly");
    }

    struct SlowModel {
        delay: std::time::Duration,
    }

    impl ProjectionReadModel for SlowModel {
        fn list_executions(&self, _limit: usize) -> Result<Vec<ExecutionStateView>> {
            std::thread::sleep(self.delay);
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn synchronous_projection_read_is_offloaded_and_bounded_by_deadline() {
        let read_delay = std::time::Duration::from_millis(400);
        let request_timeout = std::time::Duration::from_millis(30);
        let model: Arc<dyn ProjectionReadModel> = Arc::new(SlowModel { delay: read_delay });
        let service = FlightSqlProjectionService::new_local_reference(model)
            .with_serve_limits(stream_limits(1, Some(request_timeout)));
        let semaphore = Arc::clone(&service.stream_controls.semaphore);
        let started = Instant::now();

        let error = match service
            .do_get_statement(
                statement("SELECT * FROM executions"),
                Request::new(Ticket::default()),
            )
            .await
        {
            Ok(_) => panic!("slow projection read should exceed its deadline"),
            Err(error) => error,
        };
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert!(
            started.elapsed() < read_delay,
            "the synchronous model read blocked the async executor"
        );
        assert_eq!(
            semaphore.available_permits(),
            0,
            "timed-out blocking work must retain its concurrency permit"
        );

        tokio::time::sleep(read_delay + std::time::Duration::from_millis(100)).await;
        assert_eq!(semaphore.available_permits(), 1);
    }

    #[test]
    fn plan_select_star() {
        let q = plan_projection_sql("SELECT * FROM executions").unwrap();
        assert_eq!(q.columns, executions_columns());
        assert_eq!(q.limit, DEFAULT_LIMIT);
        assert!(q.status_filter.is_none());
    }

    #[test]
    fn plan_projection_and_filters_and_limit() {
        let q = plan_projection_sql(
            "SELECT execution_id, status FROM executions \
             WHERE status = 'COMPLETED' AND execution_id = '99' LIMIT 5",
        )
        .unwrap();
        assert_eq!(q.columns, vec!["execution_id", "status"]);
        assert_eq!(q.status_filter.as_deref(), Some("COMPLETED"));
        assert_eq!(q.execution_id_filter.as_deref(), Some("99"));
        assert_eq!(q.limit, 5);
    }

    #[test]
    fn limit_is_clamped() {
        let q = plan_projection_sql("SELECT * FROM executions LIMIT 100000").unwrap();
        assert_eq!(q.limit, MAX_LIMIT);
    }

    #[test]
    fn rejects_writes_and_ddl() {
        for sql in [
            "INSERT INTO executions VALUES ('x')",
            "UPDATE executions SET status = 'x'",
            "DELETE FROM executions",
            "DROP TABLE executions",
        ] {
            assert!(plan_projection_sql(sql).is_err(), "should reject: {sql}");
        }
    }

    #[test]
    fn rejects_unknown_table_column_and_join() {
        assert!(plan_projection_sql("SELECT * FROM secrets").is_err());
        assert!(plan_projection_sql("SELECT password FROM executions").is_err());
        assert!(plan_projection_sql(
            "SELECT * FROM executions JOIN other ON executions.x = other.y"
        )
        .is_err());
        assert!(plan_projection_sql("SELECT * FROM executions WHERE event_count = 3").is_err());
    }

    #[test]
    fn executes_to_projected_batch() {
        let model = FakeModel {
            rows: vec![row("1", "COMPLETED", true), row("2", "RUNNING", false)],
        };
        let query = plan_projection_sql(
            "SELECT execution_id, status FROM executions WHERE status = 'completed'",
        )
        .unwrap();
        let batch = execute_projection_query(&model, &query).unwrap();
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(batch.num_rows(), 1);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ids.value(0), "1");
    }

    #[test]
    fn full_batch_schema_is_secret_free() {
        // The schema is exactly the projected read-model columns — no payload
        // body columns (result/error/context/workload) exist.
        let cols = executions_columns();
        for banned in ["result", "error", "context", "workload", "payload"] {
            assert!(!cols.iter().any(|c| c == banned), "leaked column {banned}");
        }
    }

    #[test]
    fn token_verifier_gate() {
        struct OnlyGood;
        impl ReadTokenVerifier for OnlyGood {
            fn verify(&self, presented_token: &str) -> bool {
                presented_token == "good"
            }
        }
        let model: Arc<dyn ProjectionReadModel> = Arc::new(FakeModel { rows: vec![] });
        let svc = FlightSqlProjectionService::new(model, Arc::new(OnlyGood));

        let mut md = tonic::metadata::MetadataMap::new();
        assert!(svc.authorize(&md).is_err(), "no header → unauthenticated");
        md.insert("authorization", "Bearer bad".parse().unwrap());
        assert!(svc.authorize(&md).is_err(), "bad token → unauthenticated");
        md.insert("authorization", "Bearer good".parse().unwrap());
        assert!(svc.authorize(&md).is_ok(), "good token → ok");
    }
}
