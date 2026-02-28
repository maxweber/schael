(ns slatedb.flush
  "Memtable flush: converts an immutable memtable to an L0 SST."
  (:require [slatedb.memtable :as mt]
            [slatedb.sst :as sst]
            [slatedb.table-store :as ts]
            [slatedb.manifest :as manifest]))

(defn flush-imm-memtable!
  "Flush an immutable memtable to an L0 SST.
   1. Build an SST from the memtable entries
   2. Write it to object store as a compacted SST
   3. Update the manifest to add the SST to L0
   Returns the new manifest state."
  [table-store object-store root-path manifest-id-atom manifest-atom
   imm-memtable compacted-sst-id config]
  (let [entries (mt/mt-entries imm-memtable)
        ;; Build SST from sorted entries
        builder (reduce sst/sst-add!
                        (sst/sst-builder config)
                        entries)
        encoded (sst/sst-build builder)
        sst-id (ts/compacted-sst-id compacted-sst-id)
        ;; Write to object store
        sst-handle (ts/write-sst table-store sst-id encoded)
        ;; Update manifest - add to L0 (front, newest first)
        [new-id new-manifest]
        (manifest/update-manifest!
         object-store root-path @manifest-id-atom
         (fn [m]
           (update m :l0 #(vec (cons {:id sst-id :info (:info encoded)} %)))))]
    (reset! manifest-id-atom new-id)
    (reset! manifest-atom new-manifest)
    sst-handle))

(defn flush-imm-wal!
  "Flush a WAL (entries in insertion order) to a WAL SST.
   1. Build a WAL SST from entries (no bloom filter)
   2. Write to object store
   Returns the SST handle."
  [table-store wal-id entries config]
  (let [builder (reduce sst/sst-add!
                        (sst/sst-builder (assoc config :min-filter-keys Integer/MAX_VALUE))
                        entries)
        encoded (sst/sst-build builder)
        sst-id (ts/wal-sst-id wal-id)]
    (ts/write-sst table-store sst-id encoded)))
