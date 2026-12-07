# Catalog upgrade: DropTable, RevokeScan and the no-downgrade rule

Operator notes for the catalog changes from noetl/ehdb#456: table drop, scan-grant
revocation, stricter object paths and never-reused snapshot ids.

## ⚠⚠ Once DropTable or RevokeScan is written, there is no downgrade

The transaction journal stores catalog mutations by variant name
(`{"Catalog": {"DropTable": {...}}}`). This release adds two variants:

- `CatalogMutation::DropTable { table_id }`
- `CatalogMutation::RevokeScan { table_id, principal }`

The change is **forward-compatible only**:

| journal contains | new binary | older binary |
| :-- | :-- | :-- |
| only `CreateTable` / `CommitSnapshot` / `GrantScan` (and non-catalog records) | opens | opens |
| any `DropTable` or `RevokeScan` record | opens | **refuses to open the store** |

An older binary decodes the journal with unknown variants denied, so the first
`DropTable` or `RevokeScan` record it meets is a hard replay error. It cannot skip the
record. Skipping would also be wrong: it would resurrect a dropped table or a revoked
grant. **After the first such record is committed, the only supported versions are this
release and later ones.**

Installing the new binary writes nothing new. The point of no return is the first
**drop-table or revoke-scan request** that commits.

## Upgrade steps

1. **Back up first.** With writers stopped or quiesced, copy:
   - the transaction journal (the `LocalJsonlTransactionLog` file that
     `LocalReferenceRuntime::open` is given), and
   - the object store root (the `LocalObjectStore` directory).

   Take both copies at the same moment. A journal backup without its objects (or the
   reverse) cannot be restored consistently.
2. **Roll the new version out to every process that reads the store** (service, workers,
   replay and inspection tools, replicas) before anyone issues a drop or a revoke. A
   single old reader left behind will fail to open the store as soon as one of those
   records lands.
3. **Verify** on each node that the new binary reopens the existing journal (a full
   replay), that tables, snapshots and scan grants match what was there before, and that
   scans of existing snapshots still read their objects.
4. **Only then** allow `DropTable` / `RevokeScan` to be issued.

## Rolling back

- **Before any `DropTable` or `RevokeScan` record exists**, rolling back is safe: stop the
  new binary and start the old one on the same journal and object store. The new
  version writes nothing an older version cannot read until one of those two mutations
  is committed.
- **After such a record exists**, an older binary cannot open the store. The only way
  back to an older version is to restore the step 1 backup, which **loses every write
  committed since the backup**, not just the drops and revokes. Treat this as disaster
  recovery, not as a rollback procedure.

To check whether a journal has crossed the line, look for a `DropTable` or `RevokeScan`
**mutation key**, not just the words: a table or principal name may legitimately contain
them. Mutations are externally tagged, so the key is always followed by `:` and an
object. A quick check (serde_json writes compact JSON, so no whitespace around `:`):

```bash
grep -c -E '"(DropTable|RevokeScan)":\{' <journal-file>
```

The exact check parses each journal line (one `TransactionRecord` per line) and looks
only at catalog mutation tags, `.mutations[].Catalog`:

```bash
jq '[.mutations[]?.Catalog? | objects | keys[] | select(. == "DropTable" or . == "RevokeScan")] | length' \
  <journal-file> | awk '{ n += $1 } END { print n + 0 }'
```

A non-zero count from the `jq` check means the store can no longer be downgraded; zero
means no such record exists. The `grep` check is a fast pre-filter: zero is conclusive,
but a hit can in principle be a false positive (a string value containing the literal
text `"DropTable":{`, which no name EHDB validates can contain, but free-form payloads
might), so confirm a hit with `jq`.

## Stricter object paths

`ObjectPath` now has two validation levels:

- **Strict**, for everything new: `ObjectPath::new`, live journal appends, catalog
  snapshot-commit checks and every `LocalObjectStore` read and write. A path must be
  relative, non-empty, use only `[A-Za-z0-9/_.-]`, contain no `..` anywhere (not even
  inside a segment, such as `part..arrow`), and have no empty (`a//b`) or `.` segment and
  no trailing `/`. Snapshot file names passed to `table_snapshot_object_path` follow the
  same `..` rule. The strict rule is a subset of the pre-#456 rule, so an older binary
  can replay every path this version writes. Snapshot files must sit below
  `<tenant>/<namespace>/tables/<table_id>/`. This is compared segment by segment, so
  `.../tables/<id>/../../escape` is refused.
- **Persisted**, for decoding (JSON `Deserialize`, journal replay): the strict rule, or
  the older rule that allowed empty and `.` segments. Existing journals keep loading.
  No decoded path can be absolute or contain `..`, so nothing decoded can name a
  location outside the store root.

`LocalObjectStore` always applies the strict rule before touching the filesystem. An
object stored by an older version under a path with an empty or `.` segment still
replays into the catalog, but reading it through `LocalObjectStore` fails. Paths that
EHDB generates itself (`table_snapshot_object_path`) never have that shape. If you have
hand-built object paths like that, rewrite them before upgrading.

## Snapshot ids are never reused

A recreated table gets the same `TableId` (`TableId::for_table` is deterministic), and
`drop_table` removes catalog metadata but **leaves the table's immutable objects** under
`<tenant>/<namespace>/tables/<table_id>/snapshots/<snapshot_id>/`. To keep a new
snapshot from colliding with those objects:

- A live snapshot commit (and `LocalArrowIpcTableStore::write_batch`, before it writes
  any object) refuses a snapshot id already used by **any incarnation** of that table id,
  dropped ones included, with `AlreadyExists`.
- `InMemoryCatalog::mint_snapshot_id` probes upward from `snapshot-0001` and returns the
  first `snapshot-NNNN` not used by any incarnation (live or dropped) of the table id, so
  it fills gaps left by caller-chosen ids. `is_snapshot_id_used` checks a caller-chosen
  id.
- Replay does not apply this check, and recorded object paths are read exactly as
  written, so existing snapshots are unaffected.

Objects left behind by dropped tables are not garbage-collected. Reclaiming them is a
separate, future operation.
