(ns schael.store.cache-test
  (:require [clojure.test :refer :all]
            [schael.store :as store]
            [schael.store.cache :as cache]
            [schael.db :as db]
            [schael.config :as cfg])
  (:import [java.nio.file Files Path Paths LinkOption]
           [java.nio.file.attribute FileAttribute]))

(defn- tmp-dir
  "Create a unique temp directory for a test."
  ^Path [label]
  (Files/createTempDirectory label (into-array FileAttribute [])))

(defn- rm-rf
  "Recursively delete a directory."
  [^Path root]
  (when (Files/exists root (into-array LinkOption []))
    (with-open [stream (Files/walk root Integer/MAX_VALUE
                                    (into-array java.nio.file.FileVisitOption []))]
      (doseq [^Path p (reverse (vec (iterator-seq (.iterator stream))))]
        (Files/deleteIfExists p)))))

(defn- ba [^String s] (.getBytes s))
(defn- bs [^bytes b] (String. b))

;; --- Unit tests ---

(deftest test-cache-hit-miss
  (let [cache-dir (tmp-dir "cache-hit-miss")
        remote    (store/mem-store)
        cached    (cache/cached-object-store remote {:cache-dir (str cache-dir)})]
    (try
      (testing "miss returns nil for nonexistent key"
        (is (nil? (store/get-object cached "nope"))))

      (testing "miss fetches from remote and caches locally"
        (store/put-object remote "obj/a" (ba "hello"))
        (is (= "hello" (bs (store/get-object cached "obj/a"))))
        ;; Second read should come from cache (verify by clearing remote)
        (store/delete-object remote "obj/a")
        (is (= "hello" (bs (store/get-object cached "obj/a")))))

      (finally (rm-rf cache-dir)))))

(deftest test-get-range-from-cache
  (let [cache-dir (tmp-dir "cache-range")
        remote    (store/mem-store)
        cached    (cache/cached-object-store remote {:cache-dir (str cache-dir)})]
    (try
      (testing "get-range fetches full object, caches it, slices"
        (store/put-object remote "data.bin" (ba "0123456789"))
        (is (= "345" (bs (store/get-range cached "data.bin" 3 6))))
        ;; Full object should now be cached
        (store/delete-object remote "data.bin")
        (is (= "678" (bs (store/get-range cached "data.bin" 6 9)))))

      (finally (rm-rf cache-dir)))))

(deftest test-put-write-through
  (let [cache-dir (tmp-dir "cache-put")
        remote    (store/mem-store)
        cached    (cache/cached-object-store remote {:cache-dir (str cache-dir)})]
    (try
      (testing "put-object writes to both remote and cache"
        (store/put-object cached "obj/b" (ba "world"))
        ;; Remote has it
        (is (= "world" (bs (store/get-object remote "obj/b"))))
        ;; Cache has it (read without remote)
        (store/delete-object remote "obj/b")
        (is (= "world" (bs (store/get-object cached "obj/b")))))

      (finally (rm-rf cache-dir)))))

(deftest test-delete-removes-from-cache
  (let [cache-dir (tmp-dir "cache-delete")
        remote    (store/mem-store)
        cached    (cache/cached-object-store remote {:cache-dir (str cache-dir)})]
    (try
      (store/put-object cached "obj/c" (ba "data"))
      (store/delete-object cached "obj/c")
      (is (nil? (store/get-object remote "obj/c")))
      (is (nil? (store/get-object cached "obj/c")))

      (finally (rm-rf cache-dir)))))

(deftest test-list-prefix-passthrough
  (let [cache-dir (tmp-dir "cache-list")
        remote    (store/mem-store)
        cached    (cache/cached-object-store remote {:cache-dir (str cache-dir)})]
    (try
      (store/put-object remote "dir/x" (ba "1"))
      (store/put-object remote "dir/y" (ba "2"))
      (store/put-object remote "other/z" (ba "3"))
      (is (= ["dir/x" "dir/y"] (store/list-prefix cached "dir/")))

      (finally (rm-rf cache-dir)))))

(deftest test-exists-passthrough
  (let [cache-dir (tmp-dir "cache-exists")
        remote    (store/mem-store)
        cached    (cache/cached-object-store remote {:cache-dir (str cache-dir)})]
    (try
      (store/put-object remote "yes" (ba "1"))
      (is (true? (store/exists? cached "yes")))
      (is (false? (store/exists? cached "no")))

      (finally (rm-rf cache-dir)))))

(deftest test-eviction
  (let [cache-dir (tmp-dir "cache-evict")
        ;; max 10 bytes — each object is 5 bytes
        remote (store/mem-store)
        cached (cache/cached-object-store remote {:cache-dir       (str cache-dir)
                                                  :max-cache-bytes 10})]
    (try
      ;; Write 4 objects = 20 bytes, well over 10-byte budget.
      ;; Space out mtimes so eviction order is deterministic.
      (doseq [i (range 4)]
        (store/put-object cached (str "f" i) (ba (format "%05d" i)))
        (Thread/sleep 15))
      ;; Call evict! directly for deterministic behavior
      (cache/evict! (:cache-root cached) (:max-bytes cached))
      ;; Cache should be within budget
      (let [cache-root (:cache-root cached)
            files (with-open [s (Files/walk cache-root Integer/MAX_VALUE
                                            (into-array java.nio.file.FileVisitOption []))]
                    (->> (iterator-seq (.iterator s))
                         (filter #(Files/isRegularFile % (into-array LinkOption [])))
                         (vec)))
            total (reduce + 0 (map #(Files/size %) files))]
        (is (<= total 10) (str "Cache should be within budget, got " total " bytes")))

      (finally (rm-rf cache-dir)))))

(deftest test-integration-with-open-db
  (let [cache-dir (str (tmp-dir "cache-integ"))
        remote    (store/mem-store)
        config    (assoc cfg/default-config
                         :cache-dir cache-dir
                         :wal-flush-bytes 256
                         :compaction-poll-ms 60000
                         :flush-poll-ms 50)]
    (try
      ;; Phase 1: open DB with cache, write data, flush, close
      (let [d (db/open-db remote "db" config)]
        (doseq [i (range 20)]
          (db/db-put d (ba (format "key%04d" i)) (ba (format "val%04d" i))))
        (Thread/sleep 300)
        (db/close-db d))

      ;; Verify cache directory has files
      (let [cache-root (Paths/get cache-dir (into-array String []))
            files (with-open [s (Files/walk cache-root Integer/MAX_VALUE
                                            (into-array java.nio.file.FileVisitOption []))]
                    (->> (iterator-seq (.iterator s))
                         (filter #(Files/isRegularFile % (into-array LinkOption [])))
                         (vec)))]
        (is (pos? (count files)) "Cache dir should contain cached SST files"))

      ;; Phase 2: reopen and read — should hit cache
      (let [d (db/open-db remote "db" config)]
        (try
          (doseq [i (range 20)]
            (is (= (format "val%04d" i)
                   (bs (db/db-get d (ba (format "key%04d" i)))))
                (str "Key " i " should be readable through cache")))
          (finally
            (db/close-db d))))

      (finally
        (rm-rf (Paths/get cache-dir (into-array String [])))))))
