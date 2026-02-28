(ns slatedb.iterators
  "Merge iterator implementation using a PriorityQueue.
   Merges multiple sorted iterators, ordering by (key ASC, seq DESC).
   With dedup enabled, returns only the highest-seq entry per key."
  (:import [java.util PriorityQueue Comparator]))

;; Each heap entry: {:entry RowEntry, :index int, :iter-state atom-of-remaining-seq}

(def ^:private heap-comparator
  "Compare heap entries: key ascending, seq descending (for same key)."
  (reify Comparator
    (compare [_ a b]
      (let [ea (:entry a) eb (:entry b)
            ^bytes ka (:key ea) ^bytes kb (:key eb)
            len (min (alength ka) (alength kb))
            key-cmp (loop [i 0]
                      (if (>= i len)
                        (Long/compare (alength ka) (alength kb))
                        (let [diff (- (Byte/toUnsignedInt (aget ka i))
                                      (Byte/toUnsignedInt (aget kb i)))]
                          (if (zero? diff)
                            (recur (inc i))
                            diff))))]
        (if (zero? key-cmp)
          ;; Same key: higher seq first (descending)
          (Long/compare ^long (:seq eb) ^long (:seq ea))
          key-cmp)))))

(defn merge-iterator
  "Create a merge iterator from multiple sequences of RowEntry.
   Each source is a seq of RowEntry maps sorted by (key ASC, seq DESC).
   Options:
     :dedup - if true (default), returns only highest-seq entry per key,
              except merge operands are passed through."
  ([sources] (merge-iterator sources {:dedup true}))
  ([sources {:keys [dedup] :or {dedup true}}]
   (let [pq (PriorityQueue. (max 1 (count sources)) heap-comparator)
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
  "Skip entries in a seq until key >= target-key."
  [entries ^bytes target-key]
  (drop-while
   (fn [entry]
     (let [^bytes k (:key entry)
           len (min (alength k) (alength target-key))]
       (loop [i 0]
         (if (>= i len)
           (neg? (Long/compare (alength k) (alength target-key)))
           (let [diff (- (Byte/toUnsignedInt (aget k i))
                         (Byte/toUnsignedInt (aget target-key i)))]
             (cond
               (neg? diff) true
               (pos? diff) false
               :else (recur (inc i))))))))
   entries))
