(ns slatedb.compaction
  "Size-tiered compaction scheduler and executor.

   Size-tiered compaction works by:
   1. L0 SSTs accumulate from memtable flushes (overlapping key ranges)
   2. When enough L0 SSTs exist, merge them into a sorted run
   3. When enough similar-sized sorted runs exist, merge them into a larger run

   The scheduler picks compaction candidates. The executor performs the merge."
  (:require [slatedb.sst :as sst]
            [slatedb.block :as block]
            [slatedb.table-store :as ts]
            [slatedb.manifest :as manifest]
            [slatedb.iterators :as iters]
            [slatedb.types :as t]))

;; --- Compaction Scheduler ---

(defn should-compact-l0?
  "Check if L0 has enough SSTs to trigger compaction."
  [manifest config]
  (>= (count (:l0 manifest)) (:min-compaction-sources config)))

(defn- sst-size-estimate
  "Estimate the size of an SST from its info."
  [sst-handle]
  (let [info (:info sst-handle)]
    (+ (or (:index-offset info) 0)
       (or (:index-len info) 0)
       (or (:filter-len info) 0)
       10))) ;; footer

(defn- sorted-run-size
  "Total estimated size of a sorted run."
  [sorted-run]
  (reduce + 0 (map sst-size-estimate (:ssts sorted-run))))

(defn pick-l0-compaction
  "Pick L0 SSTs for compaction. Returns {:sources [sst-handles] :destination run-id} or nil."
  [manifest config]
  (when (should-compact-l0? manifest config)
    (let [l0 (:l0 manifest)
          n (min (count l0) (:max-compaction-sources config))
          ;; Take the oldest N L0 SSTs (end of the list, since newest are at front)
          sources (vec (take-last n l0))
          ;; New sorted run ID
          next-run-id (inc (reduce max 0 (map :id (:compacted manifest))))]
      {:sources sources
       :destination next-run-id
       :type :l0})))

(defn pick-sorted-run-compaction
  "Pick sorted runs for size-tiered compaction. Returns spec or nil."
  [manifest config]
  (let [runs (:compacted manifest)
        n (count runs)]
    (when (>= n (:min-compaction-sources config))
      ;; Find a contiguous range of similarly-sized runs
      (let [threshold (:include-size-threshold config)
            sizes (mapv sorted-run-size runs)]
        (loop [start 0 best nil]
          (if (>= start n)
            best
            (let [;; Find longest run of similar sizes starting at 'start'
                  base-size (nth sizes start)
                  end (loop [j (inc start)]
                        (if (or (>= j n)
                                (> (nth sizes j) (* base-size threshold)))
                          j
                          (recur (inc j))))
                  run-len (- end start)]
              (if (and (>= run-len (:min-compaction-sources config))
                       (or (nil? best) (> run-len (count (:sources best)))))
                (let [sources (subvec runs start (min end (+ start (:max-compaction-sources config))))
                      next-run-id (inc (reduce max 0 (map :id runs)))]
                  (recur (inc start)
                         {:sources sources
                          :destination next-run-id
                          :type :sorted-run}))
                (recur (inc start) best)))))))))

;; --- Compaction Executor ---

(defn merge-sst-entries
  "Merge entries from multiple SSTs using the merge iterator.
   Returns a deduped, sorted seq of RowEntry."
  [table-store sst-handles]
  (let [sources (map (fn [handle]
                       (ts/read-all-entries table-store (:id handle)))
                     sst-handles)]
    (iters/merge-iter-seq (iters/merge-iterator sources))))

(defn execute-compaction!
  "Execute a compaction:
   1. Read all entries from source SSTs
   2. Merge and dedup them
   3. Write new SST(s) as a sorted run
   4. Update manifest
   Returns the new manifest."
  [table-store object-store root-path manifest-id-atom manifest-atom
   compaction-spec config]
  (let [{:keys [sources destination type]} compaction-spec
        ;; Collect all source SST handles
        source-ssts (if (= type :l0)
                      sources
                      (mapcat :ssts sources))
        ;; Merge all entries
        merged-entries (merge-sst-entries table-store source-ssts)
        ;; Filter tombstones at the bottom level (if no older data exists)
        ;; For now, keep tombstones (they're needed for correctness during reads)
        ;; Build new SST(s)
        ;; For simplicity, write one SST per sorted run
        builder (reduce (fn [b entry]
                          ;; Skip tombstones only if this is the bottom-most compaction
                          (sst/sst-add! b entry))
                        (sst/sst-builder config)
                        merged-entries)
        encoded (sst/sst-build builder)
        sst-id (ts/compacted-sst-id destination)
        _ (ts/write-sst table-store sst-id encoded)
        new-sst-handle {:id sst-id :info (:info encoded)}
        new-sorted-run {:id destination :ssts [new-sst-handle]}
        ;; Update manifest
        source-ids (set (map :id source-ssts))
        [new-id new-manifest]
        (manifest/update-manifest!
         object-store root-path @manifest-id-atom
         (fn [m]
           (let [m (if (= type :l0)
                     ;; Remove compacted L0 SSTs
                     (update m :l0 (fn [l0]
                                     (vec (remove #(source-ids (:id %)) l0))))
                     ;; Remove compacted sorted runs
                     (update m :compacted (fn [runs]
                                            (vec (remove #(some (fn [src] (= (:id src) (:id %)))
                                                                sources)
                                                         runs)))))]
             ;; Add new sorted run
             (update m :compacted conj new-sorted-run))))]
    (reset! manifest-id-atom new-id)
    (reset! manifest-atom new-manifest)
    ;; Optionally delete old SSTs (GC)
    (doseq [sst source-ssts]
      (try
        (ts/delete-sst table-store (:id sst))
        (catch Exception _)))
    new-manifest))

;; --- Compaction Loop ---

(defn run-compaction-once!
  "Run one round of compaction if needed. Returns true if compaction was performed."
  [table-store object-store root-path manifest-id-atom manifest-atom config]
  (let [m @manifest-atom]
    ;; Try L0 compaction first
    (if-let [spec (pick-l0-compaction m config)]
      (do (execute-compaction! table-store object-store root-path
                               manifest-id-atom manifest-atom spec config)
          true)
      ;; Try sorted run compaction
      (if-let [spec (pick-sorted-run-compaction m config)]
        (do (execute-compaction! table-store object-store root-path
                                 manifest-id-atom manifest-atom spec config)
            true)
        false))))
