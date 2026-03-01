(ns schael.db
  "Core SlateDB API: open, close, get, put, delete, scan, write-batch.

   Architecture:
   - Single atom holds DB state (memtable, imm-memtables, manifest)
   - Writes go to memtable + WAL
   - Background flusher moves immutable memtables to L0 SSTs
   - Background compactor merges L0 and sorted runs
   - Reads check memtable → immutable memtables → L0 → sorted runs"
  (:require [schael.types :as t]
            [schael.config :as cfg]
            [schael.store :as store]
            [schael.store.cache :as cache]
            [schael.memtable :as mt]
            [schael.sst :as sst]
            [schael.block :as block]
            [schael.bloom :as bloom]
            [schael.table-store :as ts]
            [schael.manifest :as manifest]
            [schael.recovery :as recovery]
            [schael.flush :as flush]
            [schael.compaction :as compaction]
            [schael.iterators :as iters])
  (:import [java.util.concurrent.atomic AtomicLong AtomicBoolean]
           [java.util.concurrent LinkedBlockingQueue TimeUnit]
           [java.util.concurrent.locks ReentrantLock]))

;; --- DB State ---

(defrecord DbState
  [memtable           ;; current writable memtable
   imm-memtables      ;; vector of immutable memtables (newest first)
   manifest            ;; current manifest map
   manifest-id         ;; atom of current manifest ID
   next-seq            ;; AtomicLong - next sequence number
   next-wal-id         ;; AtomicLong - next WAL ID
   next-compacted-id   ;; AtomicLong - next compacted SST ID
   wal-entries         ;; atom of current WAL entries (for flushing)
   ])

;; --- DB Handle ---

(defrecord Db
  [state              ;; atom of DbState
   object-store       ;; ObjectStore implementation
   table-store        ;; TableStore
   root-path          ;; string
   config             ;; config map
   manifest-id-atom   ;; atom of manifest ID
   manifest-atom      ;; atom of manifest map
   wal-lock           ;; ReentrantLock for WAL ordering
   flush-queue        ;; LinkedBlockingQueue for flush notifications
   running            ;; AtomicBoolean
   flusher-thread     ;; Thread
   compactor-thread   ;; Thread
   ])

;; --- Read Path ---

(defn- compare-keys
  "Unsigned lexicographic comparison of byte arrays."
  [^bytes a ^bytes b]
  (let [len (min (alength a) (alength b))]
    (loop [i 0]
      (if (>= i len)
        (Long/compare (alength a) (alength b))
        (let [diff (- (Byte/toUnsignedInt (aget a i))
                      (Byte/toUnsignedInt (aget b i)))]
          (if (zero? diff)
            (recur (inc i))
            diff))))))

(defn- get-from-memtable
  "Look up a key in a memtable. Returns RowEntry or nil."
  [memtable ^bytes key]
  (mt/mt-get memtable key))

(defn- get-from-l0
  "Search L0 SSTs for a key (newest first). Returns RowEntry or nil."
  [^Db db l0-ssts ^bytes key]
  (reduce (fn [_ sst-handle]
            (when-let [entry (ts/lookup-key-in-sst (:table-store db) sst-handle key)]
              (reduced entry)))
          nil
          l0-ssts))

(defn- get-from-sorted-runs
  "Search sorted runs for a key. Returns RowEntry or nil."
  [^Db db sorted-runs ^bytes key]
  (reduce (fn [_ sorted-run]
            (let [ssts (:ssts sorted-run)]
              ;; Binary search for which SST might contain this key
              (reduce (fn [_ sst-handle]
                        (let [info (:info sst-handle)]
                          (when (and (:first-key info) (:last-key info)
                                     (<= (compare-keys (:first-key info) key) 0)
                                     (>= (compare-keys (:last-key info) key) 0))
                            (when-let [entry (ts/lookup-key-in-sst
                                             (:table-store db) sst-handle key)]
                              (reduced entry)))))
                      nil
                      ssts)))
          nil
          sorted-runs))

(defn db-get
  "Get a value by key. Returns byte array or nil (if not found or tombstone)."
  [^Db db ^bytes key]
  (let [state @(:state db)
        ;; 1. Check current memtable
        entry (get-from-memtable (:memtable state) key)]
    (if entry
      (when-not (t/tombstone? (:value entry))
        (t/value-bytes (:value entry)))
      ;; 2. Check immutable memtables
      (let [entry (reduce (fn [_ imm]
                            (when-let [e (get-from-memtable imm key)]
                              (reduced e)))
                          nil
                          (:imm-memtables state))]
        (if entry
          (when-not (t/tombstone? (:value entry))
            (t/value-bytes (:value entry)))
          ;; 3. Check L0 SSTs
          (let [entry (get-from-l0 db (:l0 @(:manifest-atom db)) key)]
            (if entry
              (when-not (t/tombstone? (:value entry))
                (t/value-bytes (:value entry)))
              ;; 4. Check sorted runs
              (let [entry (get-from-sorted-runs db (:compacted @(:manifest-atom db)) key)]
                (when (and entry (not (t/tombstone? (:value entry))))
                  (t/value-bytes (:value entry)))))))))))

;; --- Write Path ---

(defn- maybe-freeze-memtable!
  "If memtable exceeds WAL flush size, freeze it and start a new one."
  [^Db db]
  (let [state @(:state db)
        memtable (:memtable state)]
    (when (>= (mt/mt-size memtable) (:wal-flush-bytes (:config db)))
      ;; Freeze: move current memtable to immutable list, create new one
      (let [wal-id (.getAndIncrement ^AtomicLong (:next-wal-id (first (vals @(:state db)))))]
        (swap! (:state db)
               (fn [s]
                 (let [current-wal-id (.getAndIncrement ^AtomicLong (:next-wal-id s))]
                   (assoc s
                          :memtable (mt/create-memtable)
                          :imm-memtables (vec (cons (:memtable s) (:imm-memtables s)))))))
        ;; Notify flusher
        (.put ^LinkedBlockingQueue (:flush-queue db) :flush)))))

(defn- write-entry!
  "Write a single entry to the DB."
  [^Db db entry]
  (let [lock (:wal-lock db)]
    (.lock ^ReentrantLock lock)
    (try
      (let [state @(:state db)
            seq-num (.getAndIncrement ^AtomicLong (:next-seq state))
            entry (assoc entry :seq seq-num)]
        (mt/mt-put! (:memtable state) entry))
      (finally
        (.unlock ^ReentrantLock lock))))
  ;; Check if we need to flush
  (when (>= (mt/mt-size (:memtable @(:state db))) (:wal-flush-bytes (:config db)))
    (swap! (:state db)
           (fn [s]
             (assoc s
                    :memtable (mt/create-memtable)
                    :imm-memtables (vec (cons (:memtable s) (:imm-memtables s))))))
    (.put ^LinkedBlockingQueue (:flush-queue db) :flush)))

(defn db-put
  "Put a key-value pair."
  [^Db db ^bytes key ^bytes value]
  (write-entry! db (t/row-entry key (t/value-entry value) 0)))

(defn db-delete
  "Delete a key (write tombstone)."
  [^Db db ^bytes key]
  (write-entry! db (t/row-entry key t/tombstone 0)))

(defn db-write-batch
  "Write a batch of entries atomically (all get consecutive seq numbers)."
  [^Db db entries]
  (let [lock (:wal-lock db)]
    (.lock ^ReentrantLock lock)
    (try
      (let [state @(:state db)]
        (doseq [entry entries]
          (let [seq-num (.getAndIncrement ^AtomicLong (:next-seq state))
                entry (assoc entry :seq seq-num)]
            (mt/mt-put! (:memtable state) entry))))
      (finally
        (.unlock ^ReentrantLock lock))))
  ;; Check if we need to flush
  (when (>= (mt/mt-size (:memtable @(:state db))) (:wal-flush-bytes (:config db)))
    (swap! (:state db)
           (fn [s]
             (assoc s
                    :memtable (mt/create-memtable)
                    :imm-memtables (vec (cons (:memtable s) (:imm-memtables s))))))
    (.put ^LinkedBlockingQueue (:flush-queue db) :flush)))

;; --- Scan ---

(defn- scan-forward
  "Forward scan implementation."
  [^Db db state m start-key end-key]
  (let [;; 1. Current memtable
        mt-entries (if start-key
                     (mt/mt-entries-from (:memtable state) start-key)
                     (mt/mt-entries (:memtable state)))
        ;; 2. Immutable memtables
        imm-entries (map (fn [imm]
                           (if start-key
                             (mt/mt-entries-from imm start-key)
                             (mt/mt-entries imm)))
                         (:imm-memtables state))
        ;; 3. L0 SSTs
        l0-entries (map (fn [sst-handle]
                          (let [entries (ts/read-all-entries (:table-store db) (:id sst-handle))]
                            (if start-key
                              (iters/seek-iter entries start-key)
                              entries)))
                        (:l0 m))
        ;; 4. Sorted runs
        sr-entries (mapcat (fn [sorted-run]
                             (map (fn [sst-handle]
                                    (let [entries (ts/read-all-entries
                                                   (:table-store db) (:id sst-handle))]
                                      (if start-key
                                        (iters/seek-iter entries start-key)
                                        entries)))
                                  (:ssts sorted-run)))
                           (:compacted m))
        ;; Merge all sources
        all-sources (concat [mt-entries] imm-entries l0-entries sr-entries)
        merged (iters/merge-iter-seq (iters/merge-iterator all-sources))
        ;; Filter tombstones and apply end-key
        result (->> merged
                    (remove #(t/tombstone? (:value %)))
                    (map (fn [entry]
                           {:key (:key entry)
                            :value (t/value-bytes (:value entry))})))]
    (if end-key
      (take-while #(neg? (compare-keys (:key %) end-key)) result)
      result)))

(defn- scan-reverse
  "Reverse scan implementation. Returns keys in [start-key, end-key) in descending order."
  [^Db db state m start-key end-key]
  (let [;; 1. Current memtable (reverse, filtered to < end-key)
        mt-entries (if end-key
                     (mt/mt-entries-to-reverse (:memtable state) end-key)
                     (mt/mt-entries-reverse (:memtable state)))
        ;; 2. Immutable memtables
        imm-entries (map (fn [imm]
                           (if end-key
                             (mt/mt-entries-to-reverse imm end-key)
                             (mt/mt-entries-reverse imm)))
                         (:imm-memtables state))
        ;; 3. L0 SSTs (reverse, seek to < end-key)
        l0-entries (map (fn [sst-handle]
                          (let [entries (ts/read-all-entries-reverse
                                        (:table-store db) (:id sst-handle))]
                            (if end-key
                              (iters/rseek-iter entries end-key)
                              entries)))
                        (:l0 m))
        ;; 4. Sorted runs (reverse)
        sr-entries (mapcat (fn [sorted-run]
                             (map (fn [sst-handle]
                                    (let [entries (ts/read-all-entries-reverse
                                                   (:table-store db) (:id sst-handle))]
                                      (if end-key
                                        (iters/rseek-iter entries end-key)
                                        entries)))
                                  (:ssts sorted-run)))
                           (:compacted m))
        ;; Merge all sources in reverse
        all-sources (concat [mt-entries] imm-entries l0-entries sr-entries)
        merged (iters/merge-iter-seq
                (iters/merge-iterator all-sources {:dedup true :reverse true}))
        ;; Filter tombstones and apply start-key (inclusive lower bound)
        result (->> merged
                    (remove #(t/tombstone? (:value %)))
                    (map (fn [entry]
                           {:key (:key entry)
                            :value (t/value-bytes (:value entry))})))]
    (if start-key
      (take-while #(>= (compare-keys (:key %) start-key) 0) result)
      result)))

(defn db-scan
  "Scan a key range. Returns a lazy seq of {:key bytes :value bytes}.
   start-key: inclusive start (nil = beginning)
   end-key: exclusive end (nil = end)
   opts: optional map with :reverse true for descending order
   Merges across all layers with dedup."
  ([^Db db] (db-scan db nil nil))
  ([^Db db start-key] (db-scan db start-key nil))
  ([^Db db start-key end-key] (db-scan db start-key end-key nil))
  ([^Db db start-key end-key opts]
   (let [state @(:state db)
         m @(:manifest-atom db)]
     (if (:reverse opts)
       (scan-reverse db state m start-key end-key)
       (scan-forward db state m start-key end-key)))))

;; --- Background Threads ---

(defn- flusher-loop
  "Background thread that flushes immutable memtables to L0 SSTs."
  [^Db db]
  (while (.get ^AtomicBoolean (:running db))
    (try
      (when (.poll ^LinkedBlockingQueue (:flush-queue db)
                   (:flush-poll-ms (:config db)) TimeUnit/MILLISECONDS)
        ;; Flush all immutable memtables
        (loop []
          (let [state @(:state db)
                imms (:imm-memtables state)]
            (when (seq imms)
              ;; Flush the oldest (last) immutable memtable
              (let [oldest (last imms)
                    compacted-id (.getAndIncrement ^AtomicLong (:next-compacted-id state))]
                (flush/flush-imm-memtable!
                 (:table-store db) (:object-store db) (:root-path db)
                 (:manifest-id-atom db) (:manifest-atom db)
                 oldest compacted-id (:config db))
                ;; Also write WAL SST for durability
                (let [wal-id (.getAndIncrement ^AtomicLong (:next-wal-id state))]
                  (flush/flush-imm-wal! (:table-store db) wal-id
                                        (mt/mt-entries oldest) (:config db)))
                ;; Remove from imm-memtables
                (swap! (:state db) update :imm-memtables
                       (fn [imms] (vec (butlast imms))))
                (recur))))))
      (catch Exception e
        (when (.get ^AtomicBoolean (:running db))
          (.printStackTrace e))))))

(defn- compactor-loop
  "Background thread that runs compaction."
  [^Db db]
  (while (.get ^AtomicBoolean (:running db))
    (try
      (Thread/sleep (:compaction-poll-ms (:config db)))
      (when (.get ^AtomicBoolean (:running db))
        (compaction/run-compaction-once!
         (:table-store db) (:object-store db) (:root-path db)
         (:manifest-id-atom db) (:manifest-atom db) (:config db)))
      (catch Exception e
        (when (.get ^AtomicBoolean (:running db))
          (.printStackTrace e))))))

;; --- Open / Close ---

(defn open-db
  "Open a SlateDB database.
   object-store: an ObjectStore implementation
   root-path: string root path in the object store
   config: optional config map (merged with defaults)"
  ([object-store root-path]
   (open-db object-store root-path {}))
  ([object-store root-path user-config]
   (let [config (merge cfg/default-config user-config)
         object-store (if-let [cache-dir (:cache-dir config)]
                        (cache/cached-object-store
                         object-store
                         {:cache-dir       cache-dir
                          :max-cache-bytes (:max-cache-bytes config)})
                        object-store)
         tstore (ts/table-store object-store root-path config)
         ;; Recovery
         {:keys [manifest manifest-id memtable max-seq next-wal-id]}
         (recovery/recover tstore object-store root-path)
         ;; Initialize state
         manifest-id-atom (atom manifest-id)
         manifest-atom (atom manifest)
         state (atom {:memtable memtable
                      :imm-memtables []
                      :next-seq (AtomicLong. (inc max-seq))
                      :next-wal-id (AtomicLong. next-wal-id)
                      :next-compacted-id (AtomicLong.
                                          (inc (reduce max 0
                                                       (map (comp :id :id)
                                                            (concat (:l0 manifest)
                                                                    (mapcat :ssts (:compacted manifest)))))))})
         running (AtomicBoolean. true)
         flush-queue (LinkedBlockingQueue.)
         db (map->Db {:state state
                       :object-store object-store
                       :table-store tstore
                       :root-path root-path
                       :config config
                       :manifest-id-atom manifest-id-atom
                       :manifest-atom manifest-atom
                       :wal-lock (ReentrantLock.)
                       :flush-queue flush-queue
                       :running running
                       :flusher-thread nil
                       :compactor-thread nil})
         ;; Start background threads
         flusher (Thread/startVirtualThread #(flusher-loop db))
         compactor (Thread/startVirtualThread #(compactor-loop db))]
     (assoc db :flusher-thread flusher :compactor-thread compactor))))

(defn close-db
  "Close the database. Flushes current memtable and stops background threads."
  [^Db db]
  ;; Stop background threads
  (.set ^AtomicBoolean (:running db) false)
  (.put ^LinkedBlockingQueue (:flush-queue db) :shutdown)
  ;; Wait for threads to finish
  (when-let [t (:flusher-thread db)]
    (.join ^Thread t 5000))
  (when-let [t (:compactor-thread db)]
    (.interrupt ^Thread t)
    (.join ^Thread t 5000))
  ;; Final flush of current memtable
  (let [state @(:state db)
        memtable (:memtable state)]
    (when-not (mt/mt-empty? memtable)
      (let [compacted-id (.getAndIncrement ^AtomicLong (:next-compacted-id state))]
        (flush/flush-imm-memtable!
         (:table-store db) (:object-store db) (:root-path db)
         (:manifest-id-atom db) (:manifest-atom db)
         memtable compacted-id (:config db)))))
  ;; Update manifest with next-wal-id
  (manifest/update-manifest!
   (:object-store db) (:root-path db) @(:manifest-id-atom db)
   (fn [m] (assoc m :next-wal-id (.get ^AtomicLong (:next-wal-id @(:state db)))))))
