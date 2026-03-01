(ns schael.config
  "Configuration for SlateDB.")

(def default-config
  {:block-size          4096
   :min-filter-keys     0
   :filter-bits-per-key 10
   :compression         :snappy    ;; :snappy or nil
   :wal-flush-bytes     (* 64 1024)
   :l0-sst-size-bytes   (* 64 1024 1024)
   :compaction-poll-ms  5000
   :flush-poll-ms       100
   :manifest-poll-ms    1000
   ;; size-tiered compaction options
   :min-compaction-sources  4
   :max-compaction-sources  8
   :include-size-threshold  4.0
   ;; local object store cache (nil = disabled)
   :cache-dir               nil
   :max-cache-bytes          (* 16 1024 1024 1024)})
