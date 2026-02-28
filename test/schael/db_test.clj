(ns schael.db-test
  (:require [clojure.test :refer :all]
            [schael.db :as db]
            [schael.config :as cfg]
            [schael.store :as store]
            [schael.types :as t]))

(def ^:private test-config
  {:wal-flush-bytes 512
   :compaction-poll-ms 60000
   :flush-poll-ms 50})

(defn- with-db [f & {:keys [config] :or {config test-config}}]
  (let [s (store/mem-store)
        d (db/open-db s "test" config)]
    (try
      (f d)
      (finally
        (db/close-db d)))))

(defn- ba [^String s] (.getBytes s))

(deftest test-put-get
  (with-db
    (fn [d]
      (db/db-put d (ba "hello") (ba "world"))
      (is (= "world" (String. ^bytes (db/db-get d (ba "hello"))))))))

(deftest test-get-nonexistent
  (with-db
    (fn [d]
      (is (nil? (db/db-get d (ba "nonexistent")))))))

(deftest test-overwrite
  (with-db
    (fn [d]
      (db/db-put d (ba "key") (ba "old"))
      (db/db-put d (ba "key") (ba "new"))
      (is (= "new" (String. ^bytes (db/db-get d (ba "key"))))))))

(deftest test-delete
  (with-db
    (fn [d]
      (db/db-put d (ba "key") (ba "val"))
      (is (some? (db/db-get d (ba "key"))))
      (db/db-delete d (ba "key"))
      (is (nil? (db/db-get d (ba "key")))))))

(deftest test-write-batch
  (with-db
    (fn [d]
      (db/db-write-batch d
        [(t/row-entry (ba "k1") (t/value-entry (ba "v1")) 0)
         (t/row-entry (ba "k2") (t/value-entry (ba "v2")) 0)
         (t/row-entry (ba "k3") (t/value-entry (ba "v3")) 0)])
      (is (= "v1" (String. ^bytes (db/db-get d (ba "k1")))))
      (is (= "v2" (String. ^bytes (db/db-get d (ba "k2")))))
      (is (= "v3" (String. ^bytes (db/db-get d (ba "k3"))))))))

(deftest test-scan-all
  (with-db
    (fn [d]
      (db/db-put d (ba "b") (ba "2"))
      (db/db-put d (ba "a") (ba "1"))
      (db/db-put d (ba "c") (ba "3"))
      (let [results (db/db-scan d)
            kvs (mapv (fn [{:keys [key value]}]
                        [(String. ^bytes key) (String. ^bytes value)])
                      results)]
        (is (= [["a" "1"] ["b" "2"] ["c" "3"]] kvs))))))

(deftest test-scan-range
  (with-db
    (fn [d]
      (doseq [c (map char (range (int \a) (int \g)))]
        (db/db-put d (ba (str c)) (ba (str (int c)))))
      (let [results (db/db-scan d (ba "c") (ba "f"))
            keys (mapv #(String. ^bytes (:key %)) results)]
        (is (= ["c" "d" "e"] keys))))))

(deftest test-scan-excludes-tombstones
  (with-db
    (fn [d]
      (db/db-put d (ba "a") (ba "1"))
      (db/db-put d (ba "b") (ba "2"))
      (db/db-put d (ba "c") (ba "3"))
      (db/db-delete d (ba "b"))
      (let [results (db/db-scan d)
            keys (mapv #(String. ^bytes (:key %)) results)]
        (is (= ["a" "c"] keys))))))

(deftest test-many-keys
  (with-db
    (fn [d]
      (doseq [i (range 200)]
        (db/db-put d (ba (format "key%05d" i)) (ba (format "val%05d" i))))
      ;; Verify all keys
      (doseq [i (range 200)]
        (is (= (format "val%05d" i)
               (String. ^bytes (db/db-get d (ba (format "key%05d" i)))))
            (str "Key " i " should be readable"))))
    :config (assoc test-config :wal-flush-bytes 256)))

(deftest test-flush-and-read
  (with-db
    (fn [d]
      ;; Write enough to trigger flush
      (doseq [i (range 100)]
        (db/db-put d (ba (format "key%04d" i)) (ba (format "val%04d" i))))
      ;; Wait for flush
      (Thread/sleep 300)
      ;; All keys should still be readable
      (doseq [i (range 100)]
        (is (some? (db/db-get d (ba (format "key%04d" i))))
            (str "Key " i " should be readable after flush"))))
    :config (assoc test-config :wal-flush-bytes 256)))

(deftest test-reopen-recovery
  (let [s (store/mem-store)
        config (assoc test-config :wal-flush-bytes 256)]
    ;; Phase 1: Write and close
    (let [d (db/open-db s "db" config)]
      (doseq [i (range 50)]
        (db/db-put d (ba (format "key%04d" i)) (ba (format "val%04d" i))))
      (Thread/sleep 300)
      (db/close-db d))
    ;; Phase 2: Reopen and verify
    (let [d (db/open-db s "db" config)]
      (try
        (doseq [i (range 50)]
          (is (some? (db/db-get d (ba (format "key%04d" i))))
              (str "Key " i " should survive close/reopen")))
        (finally
          (db/close-db d))))))

(deftest test-reopen-l0-only
  (let [s (store/mem-store)
        ;; Use default config (high threshold, snappy compression).
        ;; Nothing flushes during operation — all data sits in the
        ;; memtable until close-db flushes it to L0.
        config (assoc cfg/default-config :compaction-poll-ms 60000)]
    ;; Phase 1: Write a few keys and close
    (let [d (db/open-db s "db" config)]
      (db/db-put d (ba "name") (ba "Schäl"))
      (db/db-put d (ba "city") (ba "Köln"))
      (db/db-put d (ba "partner") (ba "Tünnes"))
      (db/close-db d))
    ;; Phase 2: Reopen and verify — data must come from L0 (no WAL replay)
    (let [d (db/open-db s "db" config)]
      (try
        (is (= "Schäl" (String. ^bytes (db/db-get d (ba "name")))))
        (is (= "Köln" (String. ^bytes (db/db-get d (ba "city")))))
        (is (= "Tünnes" (String. ^bytes (db/db-get d (ba "partner")))))
        (finally
          (db/close-db d))))))

(deftest test-delete-survives-reopen
  (let [s (store/mem-store)
        config (assoc test-config :wal-flush-bytes 256)]
    ;; Phase 1: Write, delete, close
    (let [d (db/open-db s "db" config)]
      (db/db-put d (ba "keep") (ba "yes"))
      (db/db-put d (ba "remove") (ba "no"))
      (db/db-delete d (ba "remove"))
      (Thread/sleep 300)
      (db/close-db d))
    ;; Phase 2: Verify
    (let [d (db/open-db s "db" config)]
      (try
        (is (= "yes" (String. ^bytes (db/db-get d (ba "keep")))))
        (is (nil? (db/db-get d (ba "remove"))))
        (finally
          (db/close-db d))))))

;; --- Reverse Scan Tests ---

(deftest test-reverse-scan-all
  (with-db
    (fn [d]
      (db/db-put d (ba "b") (ba "2"))
      (db/db-put d (ba "a") (ba "1"))
      (db/db-put d (ba "c") (ba "3"))
      (let [results (db/db-scan d nil nil {:reverse true})
            kvs (mapv (fn [{:keys [key value]}]
                        [(String. ^bytes key) (String. ^bytes value)])
                      results)]
        (is (= [["c" "3"] ["b" "2"] ["a" "1"]] kvs))))))

(deftest test-reverse-scan-range
  (with-db
    (fn [d]
      (doseq [c (map char (range (int \a) (int \g)))]
        (db/db-put d (ba (str c)) (ba (str (int c)))))
      (let [results (db/db-scan d (ba "c") (ba "f") {:reverse true})
            keys (mapv #(String. ^bytes (:key %)) results)]
        (is (= ["e" "d" "c"] keys))))))

(deftest test-reverse-scan-excludes-tombstones
  (with-db
    (fn [d]
      (db/db-put d (ba "a") (ba "1"))
      (db/db-put d (ba "b") (ba "2"))
      (db/db-put d (ba "c") (ba "3"))
      (db/db-delete d (ba "b"))
      (let [results (db/db-scan d nil nil {:reverse true})
            keys (mapv #(String. ^bytes (:key %)) results)]
        (is (= ["c" "a"] keys))))))

(deftest test-reverse-scan-with-overwrite
  (with-db
    (fn [d]
      (db/db-put d (ba "a") (ba "old"))
      (db/db-put d (ba "b") (ba "val"))
      (db/db-put d (ba "a") (ba "new"))
      (let [results (db/db-scan d nil nil {:reverse true})
            kvs (mapv (fn [{:keys [key value]}]
                        [(String. ^bytes key) (String. ^bytes value)])
                      results)]
        (is (= [["b" "val"] ["a" "new"]] kvs))))))

(deftest test-reverse-scan-many-keys
  (with-db
    (fn [d]
      (doseq [i (range 200)]
        (db/db-put d (ba (format "key%05d" i)) (ba (format "val%05d" i))))
      (let [results (db/db-scan d nil nil {:reverse true})
            keys (mapv #(String. ^bytes (:key %)) results)]
        (is (= 200 (count keys)))
        (is (= (format "key%05d" 199) (first keys)))
        (is (= (format "key%05d" 0) (last keys)))
        ;; Verify descending order
        (is (= keys (reverse (sort keys))))))
    :config (assoc test-config :wal-flush-bytes 256)))

(deftest test-reverse-scan-after-flush
  (with-db
    (fn [d]
      (doseq [i (range 100)]
        (db/db-put d (ba (format "key%04d" i)) (ba (format "val%04d" i))))
      ;; Wait for flush
      (Thread/sleep 300)
      (let [results (db/db-scan d nil nil {:reverse true})
            keys (mapv #(String. ^bytes (:key %)) results)]
        (is (= 100 (count keys)))
        (is (= (format "key%04d" 99) (first keys)))
        (is (= (format "key%04d" 0) (last keys)))))
    :config (assoc test-config :wal-flush-bytes 256)))

(deftest test-reverse-scan-after-reopen
  (let [s (store/mem-store)
        config (assoc test-config :wal-flush-bytes 256)]
    ;; Phase 1: Write and close
    (let [d (db/open-db s "db" config)]
      (doseq [i (range 50)]
        (db/db-put d (ba (format "key%04d" i)) (ba (format "val%04d" i))))
      (Thread/sleep 300)
      (db/close-db d))
    ;; Phase 2: Reopen and reverse scan
    (let [d (db/open-db s "db" config)]
      (try
        (let [results (db/db-scan d nil nil {:reverse true})
              keys (mapv #(String. ^bytes (:key %)) results)]
          (is (= 50 (count keys)))
          (is (= (format "key%04d" 49) (first keys)))
          (is (= (format "key%04d" 0) (last keys))))
        (finally
          (db/close-db d))))))

(deftest test-reverse-scan-range-start-only
  (with-db
    (fn [d]
      (doseq [c (map char (range (int \a) (int \g)))]
        (db/db-put d (ba (str c)) (ba (str (int c)))))
      ;; Reverse scan from "c" to end = all keys >= "c" in desc order
      (let [results (db/db-scan d (ba "c") nil {:reverse true})
            keys (mapv #(String. ^bytes (:key %)) results)]
        (is (= ["f" "e" "d" "c"] keys))))))

(deftest test-reverse-scan-range-end-only
  (with-db
    (fn [d]
      (doseq [c (map char (range (int \a) (int \g)))]
        (db/db-put d (ba (str c)) (ba (str (int c)))))
      ;; Reverse scan up to "d" (exclusive) = keys < "d" in desc order
      (let [results (db/db-scan d nil (ba "d") {:reverse true})
            keys (mapv #(String. ^bytes (:key %)) results)]
        (is (= ["c" "b" "a"] keys))))))
