(ns slatedb.wal
  "Write-Ahead Log (WAL) implementation.
   WAL entries are stored as SSTs (one SST per WAL flush).
   The WAL SST stores entries in insertion order (not sorted by key).
   On recovery, we replay WAL SSTs to rebuild the memtable."
  (:require [slatedb.sst :as sst]
            [slatedb.block :as block]
            [slatedb.types :as t]
            [slatedb.table-store :as ts]))

(defn build-wal-sst
  "Build a WAL SST from a sequence of RowEntries.
   WAL SSTs store entries in insertion order.
   The first_key in info is the minimum seq number as bytes,
   and there's no bloom filter.
   Returns the encoded SST bytes."
  [entries config]
  (let [builder (sst/sst-builder (assoc config :min-filter-keys Integer/MAX_VALUE))]
    (reduce sst/sst-add! builder entries)))

(defn flush-wal!
  "Flush a memtable to a WAL SST. Returns the SsTableHandle."
  [table-store wal-id entries config]
  (let [builder (reduce sst/sst-add!
                        (sst/sst-builder (assoc config :min-filter-keys Integer/MAX_VALUE))
                        entries)
        encoded (sst/sst-build builder)
        sst-id (ts/wal-sst-id wal-id)]
    (ts/write-sst table-store sst-id encoded)))

(defn read-wal-entries
  "Read all entries from a WAL SST. Returns seq of RowEntry."
  [table-store wal-id]
  (ts/read-all-entries table-store (ts/wal-sst-id wal-id)))
