# Schael

A pure Clojure LSM-tree key-value store, inspired by [SlateDB](https://github.com/slatedb/slatedb). Pluggable storage backends: local filesystem, in-memory, or Google Cloud Storage.

## Quick Start

```clojure
(require '[schael.db :as db]
         '[schael.store :as store])

(let [s  (store/mem-store)
      d  (db/open-db s "my-db")]
  (db/db-put d (.getBytes "name") (.getBytes "Alice"))
  (String. (db/db-get d (.getBytes "name")))  ;=> "Alice"

  ;; Range scan — returns lazy seq of {:key bytes :value bytes}
  (doseq [{:keys [key value]} (db/db-scan d)]
    (println (String. key) "->" (String. value)))

  (db/close-db d))
```

## API

All keys and values are byte arrays.

| Function | Signature | Description |
|---|---|---|
| `open-db` | `(open-db store root-path)` | Open a database |
| | `(open-db store root-path config)` | Open with custom config |
| `db-put` | `(db-put db key value)` | Write a key-value pair |
| `db-get` | `(db-get db key)` | Read a value; returns `nil` if missing |
| `db-delete` | `(db-delete db key)` | Delete a key (writes a tombstone) |
| `db-scan` | `(db-scan db)` | Scan all keys ascending |
| | `(db-scan db start)` | Scan from `start` (inclusive) |
| | `(db-scan db start end)` | Scan `[start, end)` |
| | `(db-scan db start end {:reverse true})` | Scan descending |
| `db-write-batch` | `(db-write-batch db entries)` | Atomic batch write |
| `close-db` | `(close-db db)` | Flush memtable and stop background threads |

`db-scan` returns a lazy sequence of `{:key bytes, :value bytes}` maps. Tombstones are filtered automatically.

## Storage Backends

```clojure
;; In-memory (tests / ephemeral use)
(store/mem-store)

;; Local filesystem
(store/local-fs-store "/tmp/my-db")

;; Google Cloud Storage
(require '[schael.store.gcs :as gcs])
(gcs/gcs-store "my-bucket")
(gcs/gcs-store "my-bucket" "optional/prefix/")
```

All backends implement the `ObjectStore` protocol:

```clojure
(defprotocol ObjectStore
  (put-object  [store path data])
  (get-object  [store path])
  (get-range   [store path start end])
  (list-prefix [store prefix])
  (delete-object [store path])
  (exists?     [store path]))
```

## Configuration

Pass as the third argument to `open-db`. Merged with defaults:

```clojure
{:block-size          4096
 :min-filter-keys     0
 :filter-bits-per-key 10
 :compression         :snappy     ; :snappy or nil
 :wal-flush-bytes     65536       ; 64 KB
 :l0-sst-size-bytes   67108864    ; 64 MB
 :compaction-poll-ms  5000
 :flush-poll-ms       100
 :manifest-poll-ms    1000
 :min-compaction-sources 4
 :max-compaction-sources 8
 :include-size-threshold 4.0}
```

## Architecture

Schael is a 4-layer LSM-tree:

```
Write ──► Memtable (ConcurrentSkipListMap)
              │
              ▼  flush
         Immutable Memtables
              │
              ▼  flush to SST
          L0 SSTs
              │
              ▼  compaction
         Sorted Runs
```

**Writes** go to the current memtable. When it exceeds `wal-flush-bytes`, a background flusher writes it to an L0 SST. Size-tiered compaction merges L0 SSTs into sorted runs.

**Reads** merge across all four layers, deduplicating by key and filtering tombstones. Bloom filters skip SSTs that don't contain the target key.

**Scans** produce lazy sequences that merge sorted iterators from every layer. Forward and reverse scans are supported with arbitrary `[start, end)` bounds.

**Durability** is provided by the manifest (tracks LSM-tree structure) and the memtable flush cycle. Recovery on `open-db` replays any immutable memtables not yet flushed.

**Serialization** uses Nippy for the manifest and SST index metadata, and a custom binary format for SST blocks and rows. Snappy compression is applied per-block.

## Project Structure

```
src/schael/
  db.clj            Core API: open, put, get, delete, scan, close
  store.clj         ObjectStore protocol, LocalFS and Mem implementations
  store/gcs.clj     Google Cloud Storage implementation
  config.clj        Default configuration
  memtable.clj      In-memory sorted map (ConcurrentSkipListMap)
  types.clj         RowEntry, Value, Tombstone types
  row_codec.clj     Row binary serialization
  block.clj         SST block encoding/decoding
  bloom.clj         Bloom filter
  sst.clj           Sorted String Table format
  table_store.clj   SST read/write through ObjectStore
  wal.clj           Write-Ahead Log
  manifest.clj      LSM-tree manifest management
  iterators.clj     Merge iterators and seek logic
  flush.clj         Memtable → SST flushing
  recovery.clj      Database recovery on startup
  compaction.clj    Size-tiered compaction
```

## Development

```bash
# Run tests (73 tests, ~600 assertions)
clojure -M:test

# REPL exploration
clojure -M -e "(load-file \"src/schael/getting_started.clj\")"
```

## Dependencies

- Clojure 1.12
- [Nippy](https://github.com/taoensso/nippy) — serialization
- [Snappy](https://github.com/xerial/snappy-java) — compression
- [google-cloud-storage](https://cloud.google.com/storage/docs/reference/libraries#client-libraries-install-java) — GCS backend

## License

MIT
