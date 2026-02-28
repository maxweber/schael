(ns schael.table-store
  "SST read/write operations through ObjectStore.
   Manages the mapping between SST IDs and object store paths."
  (:require [schael.store :as store]
            [schael.sst :as sst]
            [schael.bloom :as bloom]
            [schael.block :as block]))

;; SST ID types:
;; {:type :wal :id long}   - WAL SST
;; {:type :compacted :id long} - Compacted SST

(defn wal-sst-id [^long id] {:type :wal :id id})
(defn compacted-sst-id [^long id] {:type :compacted :id id})

(defn sst-path
  "Get the object store path for an SST ID."
  [root-path sst-id]
  (case (:type sst-id)
    :wal (str root-path "/wal/" (format "%020d" (:id sst-id)) ".sst")
    :compacted (str root-path "/compacted/" (format "%020d" (:id sst-id)) ".sst")))

(defrecord TableStore [object-store root-path config])

(defn table-store
  "Create a new TableStore."
  [object-store root-path config]
  (->TableStore object-store root-path config))

(defn write-sst
  "Write an encoded SST to the object store. Returns an SsTableHandle."
  [^TableStore ts sst-id encoded-sst]
  (let [path (sst-path (:root-path ts) sst-id)]
    (store/put-object (:object-store ts) path (:bytes encoded-sst))
    {:id sst-id
     :info (:info encoded-sst)
     :filter (:filter encoded-sst)}))

(defn read-sst-bytes
  "Read the raw SST bytes from the object store."
  ^bytes [^TableStore ts sst-id]
  (let [path (sst-path (:root-path ts) sst-id)]
    (store/get-object (:object-store ts) path)))

(defn open-sst
  "Open an SST and read its info. Returns {:id sst-id :info map}."
  [^TableStore ts sst-id]
  (let [^bytes raw (read-sst-bytes ts sst-id)
        info (sst/read-sst-info raw)]
    {:id sst-id :info info}))

(defn read-index
  "Read the index of an SST."
  [^TableStore ts sst-handle]
  (let [^bytes raw (read-sst-bytes ts (:id sst-handle))]
    (sst/read-sst-index raw (:info sst-handle))))

(defn read-filter
  "Read the bloom filter of an SST. Returns nil if no filter."
  [^TableStore ts sst-handle]
  (let [^bytes raw (read-sst-bytes ts (:id sst-handle))]
    (sst/read-sst-filter raw (:info sst-handle))))

(defn read-block
  "Read a specific block from an SST."
  [^TableStore ts sst-handle index block-idx]
  (let [^bytes raw (read-sst-bytes ts (:id sst-handle))]
    (sst/read-sst-block raw (:info sst-handle) index block-idx)))

(defn read-all-entries
  "Read all entries from an SST. Returns empty seq if SST was deleted by compaction."
  [^TableStore ts sst-id]
  (let [^bytes raw (read-sst-bytes ts sst-id)]
    (if raw
      (sst/read-sst-all-entries raw)
      '())))

(defn read-all-entries-reverse
  "Read all entries from an SST in reverse key order. Returns empty seq if SST was deleted by compaction."
  [^TableStore ts sst-id]
  (let [^bytes raw (read-sst-bytes ts sst-id)]
    (if raw
      (sst/read-sst-all-entries-reverse raw)
      '())))

(defn sst-might-contain-key?
  "Check if an SST might contain a key using its bloom filter.
   Returns true if no filter exists (conservative)."
  [^TableStore ts sst-handle ^bytes key]
  (if-let [bf (read-filter ts sst-handle)]
    (bloom/bloom-might-contain? bf (bloom/filter-hash key))
    true))

(defn lookup-key-in-sst
  "Look up a key in an SST. Returns RowEntry or nil.
   Uses bloom filter for early rejection, then binary search on index."
  [^TableStore ts sst-handle ^bytes key]
  (let [^bytes raw (read-sst-bytes ts (:id sst-handle))
        info (:info sst-handle)
        ;; Check bloom filter
        bf (sst/read-sst-filter raw info)]
    (when (or (nil? bf)
              (bloom/bloom-might-contain? bf (bloom/filter-hash key)))
      ;; Search index
      (let [index (sst/read-sst-index raw info)
            block-idx (sst/find-block-for-key index key)]
        (when (>= block-idx 0)
          (let [blk (sst/read-sst-block raw info index block-idx)
                entries (block/block-entries blk)]
            ;; Linear scan through block for matching key
            (first (filter #(java.util.Arrays/equals ^bytes (:key %) key) entries))))))))

(defn delete-sst
  "Delete an SST from the object store."
  [^TableStore ts sst-id]
  (let [path (sst-path (:root-path ts) sst-id)]
    (store/delete-object (:object-store ts) path)))
