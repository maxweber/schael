(ns slatedb.sst-test
  (:require [clojure.test :refer :all]
            [slatedb.types :as t]
            [slatedb.sst :as sst]
            [slatedb.bloom :as bloom]))

(defn- make-entries [n]
  (mapv (fn [i]
          (t/row-entry (.getBytes (format "key%04d" i))
                       (t/value-entry (.getBytes (format "value%04d" i)))
                       (long i) nil nil))
        (range n)))

(deftest test-sst-build-read-roundtrip
  (let [entries (make-entries 10)
        builder (reduce sst/sst-add!
                        (sst/sst-builder {:block-size 4096 :min-filter-keys 0 :filter-bits-per-key 10})
                        entries)
        encoded (sst/sst-build builder)
        read-back (sst/read-sst-all-entries (:bytes encoded))]
    (is (= 10 (count read-back)))
    (doseq [i (range 10)]
      (is (= (format "key%04d" i) (String. ^bytes (:key (nth read-back i)))))
      (is (= (format "value%04d" i) (String. ^bytes (t/value-bytes (:value (nth read-back i)))))))))

(deftest test-sst-with-compression
  (let [entries (make-entries 20)
        builder (reduce sst/sst-add!
                        (sst/sst-builder {:block-size 4096 :min-filter-keys 0
                                          :filter-bits-per-key 10 :compression :snappy})
                        entries)
        encoded (sst/sst-build builder)
        read-back (sst/read-sst-all-entries (:bytes encoded))]
    (is (= 20 (count read-back)))
    (is (= "key0000" (String. ^bytes (:key (first read-back)))))))

(deftest test-sst-info-roundtrip
  (let [entries (make-entries 5)
        builder (reduce sst/sst-add!
                        (sst/sst-builder {:block-size 4096 :min-filter-keys 0 :filter-bits-per-key 10})
                        entries)
        encoded (sst/sst-build builder)
        info (sst/read-sst-info (:bytes encoded))]
    (is (= "key0000" (String. ^bytes (:first-key info))))
    (is (= "key0004" (String. ^bytes (:last-key info))))
    (is (= 5 (:num-keys info)))))

(deftest test-sst-bloom-filter
  (let [entries (make-entries 10)
        builder (reduce sst/sst-add!
                        (sst/sst-builder {:block-size 4096 :min-filter-keys 0 :filter-bits-per-key 10})
                        entries)
        encoded (sst/sst-build builder)
        info (sst/read-sst-info (:bytes encoded))
        filter (sst/read-sst-filter (:bytes encoded) info)]
    (is (some? filter) "Filter should exist")
    ;; All keys should be found
    (doseq [i (range 10)]
      (is (bloom/bloom-might-contain? filter
            (bloom/filter-hash (.getBytes (format "key%04d" i))))))))

(deftest test-sst-no-filter-when-below-threshold
  (let [entries (make-entries 3)
        builder (reduce sst/sst-add!
                        (sst/sst-builder {:block-size 4096 :min-filter-keys 10 :filter-bits-per-key 10})
                        entries)
        encoded (sst/sst-build builder)
        info (sst/read-sst-info (:bytes encoded))]
    (is (zero? (:filter-len info)))))

(deftest test-sst-find-block-for-key
  (let [;; Create SST with small block size to get multiple blocks
        entries (make-entries 100)
        builder (reduce sst/sst-add!
                        (sst/sst-builder {:block-size 128 :min-filter-keys 0 :filter-bits-per-key 10})
                        entries)
        encoded (sst/sst-build builder)
        info (sst/read-sst-info (:bytes encoded))
        index (sst/read-sst-index (:bytes encoded) info)]
    (is (> (count index) 1) "Should have multiple blocks with small block size")
    ;; First key should be in first block
    (is (= 0 (sst/find-block-for-key index (.getBytes "key0000"))))
    ;; Non-existent key before all should return -1
    (is (= -1 (sst/find-block-for-key index (.getBytes "aaa"))))))

(deftest test-sst-multiple-blocks
  (let [entries (make-entries 50)
        builder (reduce sst/sst-add!
                        (sst/sst-builder {:block-size 128 :min-filter-keys 0 :filter-bits-per-key 10})
                        entries)
        encoded (sst/sst-build builder)
        read-back (sst/read-sst-all-entries (:bytes encoded))]
    (is (= 50 (count read-back)))
    ;; Verify ordering is maintained
    (doseq [i (range 50)]
      (is (= (format "key%04d" i) (String. ^bytes (:key (nth read-back i))))))))

(deftest test-sst-with-tombstones
  (let [entries [(t/row-entry (.getBytes "key1") (t/value-entry (.getBytes "val1")) 1 nil nil)
                 (t/row-entry (.getBytes "key2") t/tombstone 2 nil nil)
                 (t/row-entry (.getBytes "key3") (t/value-entry (.getBytes "val3")) 3 nil nil)]
        builder (reduce sst/sst-add!
                        (sst/sst-builder {:block-size 4096 :min-filter-keys 0 :filter-bits-per-key 10})
                        entries)
        encoded (sst/sst-build builder)
        read-back (sst/read-sst-all-entries (:bytes encoded))]
    (is (= 3 (count read-back)))
    (is (t/tombstone? (:value (nth read-back 1))))))
