(ns schael.bench
  "Benchmark tool for Schael, replicating SlateDB's slatedb-bencher methodology.
   Measures put/get throughput under varying workloads so results are directly
   comparable to SlateDB's nightly benchmarks."
  (:require [schael.db :as db]
            [schael.store :as store]
            [schael.store.gcs :as gcs])
  (:import [java.util ArrayDeque Random]
           [java.util.concurrent.atomic AtomicLong AtomicBoolean]
           [java.io File]))

;; ---------------------------------------------------------------------------
;; Constants (matching SlateDB exactly)
;; ---------------------------------------------------------------------------

(def ^:const STAT_DUMP_INTERVAL_MS 10000)
(def ^:const STAT_DUMP_LOOKBACK_MS 60000)
(def ^:const REPORT_INTERVAL_MS 100)

;; ---------------------------------------------------------------------------
;; FixedSet Key Generator
;; ---------------------------------------------------------------------------

(defn- random-bytes
  "Generate n random bytes."
  ^bytes [^Random rng n]
  (let [bs (byte-array n)]
    (.nextBytes rng bs)
    bs))

(defn- make-key-pool
  "Pre-generate `key-count` random keys of `key-len` bytes."
  [key-count key-len]
  (let [rng (Random.)]
    (vec (repeatedly key-count #(random-bytes rng key-len)))))

(defn- make-used-keys-tracker
  "Track keys that have been written (for targeting gets at real keys).
   Returns {:add! fn, :random-key fn}. Caps at 10000 entries."
  []
  (let [used (java.util.ArrayList.)
        lock (Object.)
        rng  (Random.)
        cap  10000]
    {:add! (fn [^bytes k]
             (locking lock
               (when (< (.size used) cap)
                 (.add used k))))
     :random-key (fn []
                   (locking lock
                     (when (pos? (.size used))
                       (.get used (.nextInt rng (.size used))))))}))

;; ---------------------------------------------------------------------------
;; Metrics (AtomicLong counters)
;; ---------------------------------------------------------------------------

(defn- make-metrics []
  {:total-puts     (AtomicLong.)
   :total-gets     (AtomicLong.)
   :total-put-bytes (AtomicLong.)
   :total-get-bytes (AtomicLong.)
   :total-get-hits  (AtomicLong.)})

(defn- snapshot-metrics
  "Take a point-in-time snapshot of the atomic counters."
  [{:keys [^AtomicLong total-puts ^AtomicLong total-gets
           ^AtomicLong total-put-bytes ^AtomicLong total-get-bytes
           ^AtomicLong total-get-hits]}]
  {:ts        (System/currentTimeMillis)
   :puts      (.get total-puts)
   :gets      (.get total-gets)
   :put-bytes (.get total-put-bytes)
   :get-bytes (.get total-get-bytes)
   :get-hits  (.get total-get-hits)})

;; ---------------------------------------------------------------------------
;; Stats Reporter Thread
;; ---------------------------------------------------------------------------

(defn- stats-reporter
  "Runs in a virtual thread. Snapshots counters every REPORT_INTERVAL_MS into
   a ring buffer. Every STAT_DUMP_INTERVAL_MS, computes delta rates from the
   oldest snapshot in the lookback window and prints + writes to dat-file."
  [metrics ^AtomicBoolean running start-ms dat-file]
  (let [ring      (ArrayDeque.)
        last-dump (AtomicLong. (System/currentTimeMillis))
        writer    (when dat-file
                    (let [f (File. ^String dat-file)]
                      (.mkdirs (.getParentFile f))
                      (let [w (java.io.PrintWriter. (java.io.FileWriter. f))]
                        (.println w "elapsed_s\tput/s\tget/s\tput_MiB/s\tget_MiB/s\thit_%")
                        (.flush w)
                        w)))]
    (try
      (while (.get running)
        (Thread/sleep REPORT_INTERVAL_MS)
        (let [snap (snapshot-metrics metrics)
              now  (:ts snap)]
          ;; Add snapshot and evict old
          (.addLast ring snap)
          (while (and (not (.isEmpty ring))
                      (> (- now (:ts (.peekFirst ring))) STAT_DUMP_LOOKBACK_MS))
            (.pollFirst ring))
          ;; Dump stats every STAT_DUMP_INTERVAL_MS
          (when (>= (- now (.get last-dump)) STAT_DUMP_INTERVAL_MS)
            (.set last-dump now)
            (when-let [oldest (.peekFirst ring)]
              (let [window-ms  (max 1 (- now (:ts oldest)))
                    window-s   (/ window-ms 1000.0)
                    elapsed-s  (/ (- now start-ms) 1000.0)
                    d-puts     (- (:puts snap) (:puts oldest))
                    d-gets     (- (:gets snap) (:gets oldest))
                    d-put-b    (- (:put-bytes snap) (:put-bytes oldest))
                    d-get-b    (- (:get-bytes snap) (:get-bytes oldest))
                    d-get-hits (- (:get-hits snap) (:get-hits oldest))
                    put-rate   (/ d-puts window-s)
                    get-rate   (/ d-gets window-s)
                    put-mib    (/ d-put-b window-s 1048576.0)
                    get-mib    (/ d-get-b window-s 1048576.0)
                    hit-pct    (if (pos? d-gets)
                                 (* 100.0 (/ d-get-hits (double d-gets)))
                                 0.0)]
                (printf "stats dump [elapsed %.1fs, put/s: %.3f (%.3f MiB/s), get/s: %.3f (%.3f MiB/s), get db hit ratio: %.3f%%, window: %.1fs, total puts: %d, total gets: %d]%n"
                        elapsed-s put-rate put-mib get-rate get-mib hit-pct window-s
                        (:puts snap) (:gets snap))
                (flush)
                (when writer
                  (.printf writer "%.1f\t%.3f\t%.3f\t%.3f\t%.3f\t%.3f%n"
                           (object-array [(double elapsed-s) put-rate get-rate put-mib get-mib hit-pct]))
                  (.flush writer)))))))
      (finally
        (when writer
          (.close writer))))))

;; ---------------------------------------------------------------------------
;; Worker Task
;; ---------------------------------------------------------------------------

(defn- worker-loop
  "Runs in a virtual thread. Each iteration: roll random 0-99, if < put-pct
   do PUT else do GET. Records metrics."
  [database key-pool used-keys metrics ^AtomicBoolean running
   {:keys [put-pct val-len]}]
  (let [rng       (Random.)
        ^AtomicLong total-puts     (:total-puts metrics)
        ^AtomicLong total-gets     (:total-gets metrics)
        ^AtomicLong total-put-bytes (:total-put-bytes metrics)
        ^AtomicLong total-get-bytes (:total-get-bytes metrics)
        ^AtomicLong total-get-hits  (:total-get-hits metrics)
        pool-size (count key-pool)
        add!      (:add! used-keys)
        rand-used (:random-key used-keys)]
    (while (.get running)
      (let [roll (.nextInt rng 100)]
        (if (< roll put-pct)
          ;; PUT
          (let [key (nth key-pool (.nextInt rng pool-size))
                val (random-bytes rng val-len)]
            (db/db-put database key val)
            (add! key)
            (.incrementAndGet total-puts)
            (.addAndGet total-put-bytes (+ (alength ^bytes key) (long val-len))))
          ;; GET
          (when-let [key (rand-used)]
            (let [result (db/db-get database key)]
              (.incrementAndGet total-gets)
              (when result
                (.incrementAndGet total-get-hits)
                (.addAndGet total-get-bytes (+ (alength ^bytes key) (alength ^bytes result)))))))))))

;; ---------------------------------------------------------------------------
;; run-benchmark
;; ---------------------------------------------------------------------------

(defn run-benchmark
  "Run a single benchmark configuration.
   Options:
     :put-pct     - percentage of ops that are puts (0-100)
     :concurrency - number of worker threads
     :duration    - duration in seconds
     :val-len     - value size in bytes (default 8192)
     :key-len     - key length in bytes (default 16)
     :key-count   - number of keys in pool
     :db-dir      - database directory (default \"bench-data/db\")
     :gcs-bucket  - GCS bucket name (uses GCS instead of local fs)
     :dat-file    - output .dat file path (optional)"
  [{:keys [put-pct concurrency duration val-len key-len key-count db-dir gcs-bucket dat-file]
    :or   {put-pct     50
           concurrency 1
           duration    60
           val-len     8192
           key-len     16
           key-count   1000
           db-dir      "bench-data/db"}}]
  (printf "=== Benchmark: put-pct=%d%%, concurrency=%d, duration=%ds, val-len=%d, key-len=%d, key-count=%d, store=%s ===%n"
          put-pct concurrency duration val-len key-len key-count
          (if gcs-bucket (str "gcs://" gcs-bucket) "local"))
  (flush)

  ;; Clean previous data (local only)
  (when-not gcs-bucket
    (let [db-path (File. ^String db-dir)]
      (when (.exists db-path)
        (doseq [f (reverse (file-seq db-path))]
          (.delete ^File f)))))

  (let [s         (if gcs-bucket
                    (gcs/gcs-store gcs-bucket "schael-bench/")
                    (store/local-fs-store db-dir))
        database  (db/open-db s "bench")
        key-pool  (make-key-pool key-count key-len)
        used-keys (make-used-keys-tracker)
        metrics   (make-metrics)
        running   (AtomicBoolean. true)
        start-ms  (System/currentTimeMillis)
        ;; Start reporter thread
        reporter  (Thread/startVirtualThread
                    (fn [] (stats-reporter metrics running start-ms dat-file)))
        ;; Start worker threads
        workers   (vec (for [_ (range concurrency)]
                         (Thread/startVirtualThread
                           (fn [] (worker-loop database key-pool used-keys metrics running
                                               {:put-pct put-pct :val-len val-len})))))]

    ;; Run for specified duration
    (Thread/sleep (* duration 1000))
    (.set running false)

    ;; Join all threads
    (doseq [^Thread w workers] (.join w 5000))
    (.join reporter 5000)

    ;; Final summary
    (let [elapsed-s  (/ (- (System/currentTimeMillis) start-ms) 1000.0)
          snap       (snapshot-metrics metrics)
          put-rate   (/ (:puts snap) elapsed-s)
          get-rate   (/ (:gets snap) elapsed-s)
          put-mib    (/ (:put-bytes snap) elapsed-s 1048576.0)
          get-mib    (/ (:get-bytes snap) elapsed-s 1048576.0)
          hit-pct    (if (pos? (:gets snap))
                       (* 100.0 (/ (:get-hits snap) (double (:gets snap))))
                       0.0)]
      (println)
      (printf "=== Final Summary (%.1fs) ===%n" elapsed-s)
      (printf "  Total puts: %d (%.3f ops/s, %.3f MiB/s)%n" (:puts snap) put-rate put-mib)
      (printf "  Total gets: %d (%.3f ops/s, %.3f MiB/s)%n" (:gets snap) get-rate get-mib)
      (printf "  Get hit ratio: %.3f%%%n" hit-pct)
      (println)
      (flush))

    (db/close-db database)))

;; ---------------------------------------------------------------------------
;; run-suite (replicates benchmark-db.sh)
;; ---------------------------------------------------------------------------

(defn run-suite
  "Run the full SlateDB benchmark matrix:
   put-pct: 20, 40, 60, 80, 100
   concurrency: 1, 32
   Each combo runs for 60s."
  [{:keys [duration val-len key-len gcs-bucket]
    :or   {duration 60 val-len 8192 key-len 16}}]
  (let [put-pcts     [20 40 60 80 100]
        concurrencies [1 32]]
    (println "=== Starting benchmark suite ===")
    (printf "  Configurations: %d put-pcts x %d concurrencies = %d runs%n"
            (count put-pcts) (count concurrencies) (* (count put-pcts) (count concurrencies)))
    (printf "  Duration per run: %ds%n" duration)
    (printf "  Estimated total: ~%d minutes%n" (long (/ (* (count put-pcts) (count concurrencies) duration) 60.0)))
    (println)
    (flush)
    (doseq [put-pct put-pcts
            conc    concurrencies]
      (let [key-count (* put-pct 1000)
            dat-file  (format "bench-data/put%d-c%d.dat" put-pct conc)]
        (run-benchmark (cond-> {:put-pct     put-pct
                                :concurrency conc
                                :duration    duration
                                :val-len     val-len
                                :key-len     key-len
                                :key-count   key-count
                                :db-dir      "bench-data/db"
                                :dat-file    dat-file}
                        gcs-bucket (assoc :gcs-bucket gcs-bucket)))))
    (println "=== Suite complete ===")))

;; ---------------------------------------------------------------------------
;; CLI argument parsing
;; ---------------------------------------------------------------------------

(defn- parse-long-opt [s]
  (Long/parseLong s))

(defn- parse-args
  "Parse CLI args into an options map."
  [args]
  (loop [args (seq args)
         opts {}]
    (if-not args
      opts
      (let [[flag & more] args]
        (if (= flag "--suite")
          (recur more (assoc opts :suite true))
          (let [[val & rest] more]
            (case flag
              "--put-pct"     (recur rest (assoc opts :put-pct (parse-long-opt val)))
              "--concurrency" (recur rest (assoc opts :concurrency (parse-long-opt val)))
              "--duration"    (recur rest (assoc opts :duration (parse-long-opt val)))
              "--val-len"     (recur rest (assoc opts :val-len (parse-long-opt val)))
              "--key-len"     (recur rest (assoc opts :key-len (parse-long-opt val)))
              "--key-count"   (recur rest (assoc opts :key-count (parse-long-opt val)))
              "--db-dir"      (recur rest (assoc opts :db-dir val))
              "--gcs-bucket"  (recur rest (assoc opts :gcs-bucket val))
              "--dat-file"    (recur rest (assoc opts :dat-file val))
              (do
                (println "Unknown flag:" flag)
                (recur more opts)))))))))

;; ---------------------------------------------------------------------------
;; Entry point
;; ---------------------------------------------------------------------------

(defn -main [& args]
  (let [opts (parse-args args)]
    (if (:suite opts)
      (run-suite (dissoc opts :suite))
      (run-benchmark (merge {:put-pct     50
                             :concurrency 1
                             :duration    60
                             :val-len     8192
                             :key-len     16
                             :key-count   1000
                             :db-dir      "bench-data/db"}
                            (dissoc opts :suite)))))
  (shutdown-agents))
