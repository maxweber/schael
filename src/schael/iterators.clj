(ns schael.iterators
  "Merge iterator implementation using a PriorityQueue.
   Merges multiple sorted iterators, ordering by (key ASC, seq DESC) for forward
   or (key DESC, seq DESC) for reverse.
   With dedup enabled, returns only the highest-seq entry per key."
  (:import [java.util PriorityQueue Comparator]))

;; Each heap entry: {:entry RowEntry, :index int, :iter-state atom-of-remaining-seq}

(defn compare-unsigned-bytes
  "Unsigned lexicographic comparison of two byte arrays."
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

(def ^:private heap-comparator
  "Compare heap entries: key ascending, seq descending (for same key)."
  (reify Comparator
    (compare [_ a b]
      (let [ea (:entry a) eb (:entry b)
            key-cmp (compare-unsigned-bytes ^bytes (:key ea) ^bytes (:key eb))]
        (if (zero? key-cmp)
          ;; Same key: higher seq first (descending)
          (Long/compare ^long (:seq eb) ^long (:seq ea))
          key-cmp)))))

(def ^:private reverse-heap-comparator
  "Compare heap entries: key descending, seq descending (for same key)."
  (reify Comparator
    (compare [_ a b]
      (let [ea (:entry a) eb (:entry b)
            key-cmp (compare-unsigned-bytes ^bytes (:key eb) ^bytes (:key ea))]
        (if (zero? key-cmp)
          ;; Same key: higher seq first (descending)
          (Long/compare ^long (:seq eb) ^long (:seq ea))
          key-cmp)))))

(defn merge-iterator
  "Create a merge iterator from multiple sequences of RowEntry.
   Each source is a seq of RowEntry maps sorted by key.
   Options:
     :dedup   - if true (default), returns only highest-seq entry per key
     :reverse - if true, expects sources in (key DESC, seq DESC) order"
  ([sources] (merge-iterator sources {:dedup true}))
  ([sources {:keys [dedup reverse] :or {dedup true reverse false}}]
   (let [cmp (if reverse reverse-heap-comparator heap-comparator)
         pq (PriorityQueue. (max 1 (count sources)) cmp)
         states (vec (map-indexed
                      (fn [idx src]
                        (let [s (atom (seq src))]
                          (when-let [entry (first @s)]
                            (swap! s rest)
                            (.add pq {:entry entry :index idx :iter-state s}))
                          s))
                      sources))]
     {:pq pq :dedup dedup})))

(defn- advance!
  "Pop the next entry from the priority queue and push the next from that iterator."
  [^PriorityQueue pq]
  (when-let [{:keys [entry index iter-state]} (.poll pq)]
    (when-let [next-entry (first @iter-state)]
      (swap! iter-state rest)
      (.add pq {:entry next-entry :index index :iter-state iter-state}))
    entry))

(defn- keys-equal?
  "Check if two byte array keys are equal."
  [^bytes a ^bytes b]
  (java.util.Arrays/equals a b))

(defn merge-iter-seq
  "Return a lazy seq of RowEntry from the merge iterator."
  [{:keys [^PriorityQueue pq dedup]}]
  (lazy-seq
   (when-not (.isEmpty pq)
     (let [entry (advance! pq)]
       (when entry
         (if dedup
           ;; Skip older versions of same key (unless merge operand)
           (do
             (when-not (= :merge (:type (:value entry)))
               ;; Skip remaining entries with same key
               (while (and (not (.isEmpty pq))
                           (keys-equal? ^bytes (:key entry)
                                        ^bytes (:key (:entry (.peek pq)))))
                 (advance! pq)))
             (cons entry (merge-iter-seq {:pq pq :dedup dedup})))
           (cons entry (merge-iter-seq {:pq pq :dedup dedup}))))))))

(defn concat-iters
  "Concatenate multiple sequences into one, no merging/dedup."
  [& seqs]
  (apply concat seqs))

(defn seek-iter
  "Skip entries in a seq until key >= target-key (for forward iteration)."
  [entries ^bytes target-key]
  (drop-while
   (fn [entry]
     (neg? (compare-unsigned-bytes ^bytes (:key entry) target-key)))
   entries))

(defn rseek-iter
  "Skip entries in a seq until key < target-key (for reverse iteration).
   Used to skip entries at or beyond the exclusive end-key."
  [entries ^bytes end-key]
  (drop-while
   (fn [entry]
     (>= (compare-unsigned-bytes ^bytes (:key entry) end-key) 0))
   entries))
