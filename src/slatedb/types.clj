(ns slatedb.types
  "Core data types for SlateDB.")

;; RowEntry represents a key-value pair that may be a tombstone or merge operand.
;; :key       - byte array
;; :value     - {:type :value :bytes ba} | {:type :merge :bytes ba} | {:type :tombstone}
;; :seq       - sequence number (long)
;; :create-ts - optional creation timestamp (long or nil)
;; :expire-ts - optional expiration timestamp (long or nil)

(defn row-entry
  "Create a RowEntry map."
  ([key value seq]
   (row-entry key value seq nil nil))
  ([key value seq create-ts expire-ts]
   {:key key :value value :seq seq :create-ts create-ts :expire-ts expire-ts}))

(defn value-entry
  "Create a Value variant."
  [^bytes bs]
  {:type :value :bytes bs})

(defn merge-entry
  "Create a Merge variant."
  [^bytes bs]
  {:type :merge :bytes bs})

(def tombstone
  "The Tombstone singleton."
  {:type :tombstone})

(defn tombstone?
  "Returns true if value is a tombstone."
  [v]
  (= :tombstone (:type v)))

(defn merge-operand?
  "Returns true if value is a merge operand."
  [v]
  (= :merge (:type v)))

(defn value-bytes
  "Returns the byte array for a value/merge, or nil for tombstone."
  [v]
  (when (not= :tombstone (:type v))
    (:bytes v)))

(defn value-len
  "Returns byte length of value, 0 for tombstone."
  [v]
  (if (tombstone? v)
    0
    (alength ^bytes (:bytes v))))
