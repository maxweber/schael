(ns schael.memtable
  "In-memory sorted key-value store backed by ConcurrentSkipListMap."
  (:require [schael.types :as t])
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

(defn- fix-same-key-seq-order
  "Given entries in (key DESC, seq ASC), lazily reorder to (key DESC, seq DESC).
   Buffers consecutive entries sharing the same key and reverses each group.
   Typically each group is size 1 (single seq per key in a memtable)."
  [entries]
  (lazy-seq
   (when (seq entries)
     (let [first-entry (first entries)
           ^bytes first-key (:key first-entry)
           ;; Collect all consecutive entries with the same key
           same-key (take-while #(java.util.Arrays/equals ^bytes (:key %) first-key) entries)
           rest-entries (drop-while #(java.util.Arrays/equals ^bytes (:key %) first-key) entries)]
       (concat (reverse same-key) (fix-same-key-seq-order rest-entries))))))

(defn mt-entries-reverse
  "Get all entries from the memtable in (key DESC, seq DESC) order."
  [memtable]
  (let [^ConcurrentSkipListMap table (:table memtable)]
    (fix-same-key-seq-order (map val (.entrySet (.descendingMap table))))))

(defn mt-entries-to-reverse
  "Get entries from the memtable with key < end-key, in (key DESC, seq DESC) order."
  [memtable ^bytes end-key]
  (let [^ConcurrentSkipListMap table (:table memtable)
        ;; headMap is exclusive; [end-key, MAX_VALUE] sorts before all entries with end-key
        ;; (because comparator is key ASC, seq DESC — MAX_VALUE is first for that key)
        search-key [end-key Long/MAX_VALUE]
        head (.headMap table search-key)]
    (fix-same-key-seq-order (map val (.entrySet (.descendingMap head))))))

(defn mt-size
  "Approximate byte size of the memtable."
  ^long [memtable]
  (.get ^java.util.concurrent.atomic.AtomicLong (:size memtable)))

(defn mt-empty?
  "True if memtable is empty."
  [memtable]
  (.isEmpty ^ConcurrentSkipListMap (:table memtable)))
