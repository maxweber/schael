(ns slatedb.recovery
  "WAL replay and crash recovery.
   On startup, we:
   1. Read the latest manifest
   2. Replay any WAL SSTs that were written since the last flush
   3. Rebuild the memtable from WAL entries"
  (:require [slatedb.manifest :as manifest]
            [slatedb.memtable :as mt]
            [slatedb.table-store :as ts]
            [slatedb.store :as store]))

(defn find-wal-ids
  "Find all WAL SST IDs in the object store."
  [object-store root-path]
  (let [prefix (str root-path "/wal/")
        paths (store/list-prefix object-store prefix)]
    (->> paths
         (map (fn [p]
                (try
                  (let [fname (last (clojure.string/split p #"/"))
                        id-str (clojure.string/replace fname #"\.sst$" "")]
                    (Long/parseLong id-str))
                  (catch Exception _ nil))))
         (remove nil?)
         (sort)
         (vec))))

(defn replay-wal
  "Replay WAL SSTs into a memtable.
   Returns {:memtable memtable :max-seq long :next-wal-id long}."
  [table-store object-store root-path manifest]
  (let [wal-ids (find-wal-ids object-store root-path)
        next-wal-id (or (:next-wal-id manifest) 0)
        ;; Only replay WAL SSTs with id >= next-wal-id in manifest
        ;; (older ones have already been flushed to L0)
        replay-ids (filter #(>= % next-wal-id) wal-ids)
        memtable (mt/create-memtable)
        max-seq (atom 0)]
    (doseq [wal-id replay-ids]
      (let [entries (ts/read-all-entries table-store (ts/wal-sst-id wal-id))]
        (doseq [entry entries]
          (mt/mt-put! memtable entry)
          (swap! max-seq #(max % (:seq entry))))))
    {:memtable memtable
     :max-seq @max-seq
     :next-wal-id (if (seq replay-ids)
                    (inc (apply max replay-ids))
                    next-wal-id)}))

(defn recover
  "Full crash recovery:
   1. Read/init manifest
   2. Replay WAL
   Returns {:manifest manifest :manifest-id long :memtable memtable
            :max-seq long :next-wal-id long}."
  [table-store object-store root-path]
  (let [[manifest-id manifest] (manifest/init-manifest! object-store root-path)
        {:keys [memtable max-seq next-wal-id]} (replay-wal table-store object-store root-path manifest)]
    {:manifest manifest
     :manifest-id manifest-id
     :memtable memtable
     :max-seq max-seq
     :next-wal-id next-wal-id}))
