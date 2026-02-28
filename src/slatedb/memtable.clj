(ns slatedb.memtable
  "In-memory sorted key-value store backed by ConcurrentSkipListMap."
  (:require [slatedb.types :as t])
  (:import [java.util.concurrent ConcurrentSkipListMap]
           [java.util Comparator]))

(def ^:private key-comparator
  "Unsigned lexicographic byte array comparator."
  (reify Comparator
    (compare [_ a b]
      (let [^bytes a a
            ^bytes b b
            len (min (alength a) (alength b))]
        (loop [i 0]
          (if (>= i len)
            (Long/compare (alength a) (alength b))
            (let [diff (- (Byte/toUnsignedInt (aget a i))
                          (Byte/toUnsignedInt (aget b i)))]
              (if (zero? diff)
                (recur (inc i))
                diff))))))))

;; SequencedKey: [key seq] sorted by (key ASC, seq DESC)
(def ^:private sequenced-key-comparator
  (reify Comparator
    (compare [_ a b]
      (let [[^bytes ka ^long sa] a
            [^bytes kb ^long sb] b
            key-cmp (.compare key-comparator ka kb)]
        (if (zero? key-cmp)
          ;; Descending seq within same key (higher seq first)
          (Long/compare sb sa)
          key-cmp)))))

(defn create-memtable
  "Create a new memtable."
  []
  {:table (ConcurrentSkipListMap. sequenced-key-comparator)
   :size (java.util.concurrent.atomic.AtomicLong. 0)})

(defn mt-put!
  "Put a row entry into the memtable."
  [memtable entry]
  (let [^ConcurrentSkipListMap table (:table memtable)
        skey [(:key entry) (:seq entry)]]
    (.put table skey entry)
    (.addAndGet ^java.util.concurrent.atomic.AtomicLong (:size memtable)
                (long (+ (alength ^bytes (:key entry))
                         (t/value-len (:value entry))
                         8)))))

(defn mt-get
  "Get the latest value for a key from the memtable.
   Returns the RowEntry with the highest seq for this key, or nil."
  [memtable ^bytes key]
  (let [^ConcurrentSkipListMap table (:table memtable)
        ;; Seek to the first entry with this key (highest seq due to DESC ordering)
        search-key [key Long/MAX_VALUE]
        entry (.ceilingEntry table search-key)]
    (when entry
      (let [[^bytes k _] (.getKey entry)]
        (when (java.util.Arrays/equals k key)
          (.getValue entry))))))

(defn mt-entries
  "Get all entries from the memtable as a seq, in (key ASC, seq DESC) order."
  [memtable]
  (map val (.entrySet ^ConcurrentSkipListMap (:table memtable))))

(defn mt-entries-from
  "Get entries from the memtable starting at the given key (inclusive)."
  [memtable ^bytes start-key]
  (let [^ConcurrentSkipListMap table (:table memtable)
        search-key [start-key Long/MAX_VALUE]
        tail (.tailMap table search-key)]
    (map val (.entrySet tail))))

(defn mt-size
  "Approximate byte size of the memtable."
  ^long [memtable]
  (.get ^java.util.concurrent.atomic.AtomicLong (:size memtable)))

(defn mt-empty?
  "True if memtable is empty."
  [memtable]
  (.isEmpty ^ConcurrentSkipListMap (:table memtable)))
