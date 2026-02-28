(ns slatedb.codec-test
  (:require [clojure.test :refer :all]
            [slatedb.types :as t]
            [slatedb.row-codec :as rc]
            [slatedb.block :as block]
            [slatedb.bloom :as bloom])
  (:import [java.nio ByteBuffer ByteOrder]))

;; --- Row Codec Tests ---

(deftest test-row-codec-value-roundtrip
  (let [first-key (.getBytes "prefix")
        entry (t/row-entry (.getBytes "prefixsuffix")
                           (t/value-entry (.getBytes "myvalue"))
                           42 nil nil)
        encoded (rc/encode-row entry first-key)
        buf (ByteBuffer/wrap encoded)]
    (.order buf ByteOrder/BIG_ENDIAN)
    (let [decoded (rc/decode-row buf)]
      (is (= 6 (:key-prefix-len decoded)))
      (is (= "suffix" (String. ^bytes (:key-suffix decoded))))
      (is (= 42 (:seq decoded)))
      (is (= :value (:type (:value decoded))))
      (is (= "myvalue" (String. ^bytes (t/value-bytes (:value decoded)))))
      (is (nil? (:create-ts decoded)))
      (is (nil? (:expire-ts decoded))))))

(deftest test-row-codec-tombstone-roundtrip
  (let [first-key (.getBytes "key")
        entry (t/row-entry (.getBytes "key1") t/tombstone 99 nil nil)
        encoded (rc/encode-row entry first-key)
        buf (ByteBuffer/wrap encoded)]
    (.order buf ByteOrder/BIG_ENDIAN)
    (let [decoded (rc/decode-row buf)]
      (is (= 3 (:key-prefix-len decoded)))
      (is (t/tombstone? (:value decoded)))
      (is (= 99 (:seq decoded))))))

(deftest test-row-codec-with-timestamps
  (let [first-key (.getBytes "")
        entry (t/row-entry (.getBytes "key") (t/value-entry (.getBytes "val"))
                           1 1000 2000)
        encoded (rc/encode-row entry first-key)
        buf (ByteBuffer/wrap encoded)]
    (.order buf ByteOrder/BIG_ENDIAN)
    (let [decoded (rc/decode-row buf)]
      (is (= 2000 (:expire-ts decoded)))
      (is (= 1000 (:create-ts decoded))))))

(deftest test-row-codec-merge-roundtrip
  (let [first-key (.getBytes "")
        entry (t/row-entry (.getBytes "key") (t/merge-entry (.getBytes "operand"))
                           5 nil nil)
        encoded (rc/encode-row entry first-key)
        buf (ByteBuffer/wrap encoded)]
    (.order buf ByteOrder/BIG_ENDIAN)
    (let [decoded (rc/decode-row buf)]
      (is (t/merge-operand? (:value decoded)))
      (is (= "operand" (String. ^bytes (t/value-bytes (:value decoded))))))))

(deftest test-restore-full-key
  (let [first-key (.getBytes "helloworld")
        full (rc/restore-full-key first-key 5 (.getBytes "there"))]
    (is (= "hellothere" (String. full)))))

(deftest test-compute-prefix-len
  (is (= 5 (rc/compute-prefix-len (.getBytes "hello") (.getBytes "helloworld"))))
  (is (= 0 (rc/compute-prefix-len (.getBytes "abc") (.getBytes "xyz"))))
  (is (= 3 (rc/compute-prefix-len (.getBytes "abc") (.getBytes "abcdef"))))
  (is (= 0 (rc/compute-prefix-len (.getBytes "") (.getBytes "abc")))))

;; --- Block Tests ---

(deftest test-block-roundtrip
  (let [bb (block/make-block-builder 4096)
        e1 (t/row-entry (.getBytes "key1") (t/value-entry (.getBytes "val1")) 1 nil nil)
        e2 (t/row-entry (.getBytes "key2") (t/value-entry (.getBytes "val2")) 2 nil nil)
        e3 (t/row-entry (.getBytes "key3") (t/value-entry (.getBytes "val3")) 3 nil nil)]
    (is (true? (block/bb-add! bb e1)))
    (is (true? (block/bb-add! bb e2)))
    (is (true? (block/bb-add! bb e3)))
    (let [blk (block/bb-build bb)
          encoded (block/encode-block blk)
          decoded (block/decode-block encoded)
          entries (block/block-entries decoded)]
      (is (= 3 (count entries)))
      (is (= "key1" (String. ^bytes (:key (nth entries 0)))))
      (is (= "key2" (String. ^bytes (:key (nth entries 1)))))
      (is (= "key3" (String. ^bytes (:key (nth entries 2)))))
      (is (= "val1" (String. ^bytes (t/value-bytes (:value (nth entries 0))))))
      (is (= 1 (:seq (nth entries 0))))
      (is (= 2 (:seq (nth entries 1)))))))

(deftest test-block-with-tombstone
  (let [bb (block/make-block-builder 4096)
        e1 (t/row-entry (.getBytes "key1") (t/value-entry (.getBytes "val1")) 1 nil nil)
        e2 (t/row-entry (.getBytes "key2") t/tombstone 2 nil nil)
        e3 (t/row-entry (.getBytes "key3") (t/value-entry (.getBytes "val3")) 3 nil nil)]
    (block/bb-add! bb e1)
    (block/bb-add! bb e2)
    (block/bb-add! bb e3)
    (let [blk (block/bb-build bb)
          entries (block/block-entries (block/decode-block (block/encode-block blk)))]
      (is (= 3 (count entries)))
      (is (t/tombstone? (:value (nth entries 1)))))))

(deftest test-block-would-fit
  (let [bb (block/make-block-builder 64)]
    ;; Empty block always accepts
    (is (block/bb-would-fit? bb
          (t/row-entry (byte-array 1000) (t/value-entry (byte-array 1000)) 0 nil nil)))
    ;; After adding one entry, check space
    (block/bb-add! bb (t/row-entry (.getBytes "k") (t/value-entry (.getBytes "v")) 0 nil nil))
    ;; A huge entry won't fit
    (is (not (block/bb-would-fit? bb
               (t/row-entry (byte-array 100) (t/value-entry (byte-array 100)) 0 nil nil))))))

(deftest test-block-empty-key-rejected
  (let [bb (block/make-block-builder 4096)]
    (is (thrown? Exception
          (block/bb-add! bb (t/row-entry (byte-array 0) (t/value-entry (.getBytes "v")) 0 nil nil))))))

;; --- Bloom Filter Tests ---

(deftest test-bloom-filter-basic
  (let [b (bloom/bloom-builder 10)]
    (bloom/bloom-add-key! b (.getBytes "key1"))
    (bloom/bloom-add-key! b (.getBytes "key2"))
    (bloom/bloom-add-key! b (.getBytes "key3"))
    (let [f (bloom/bloom-build b)]
      (is (bloom/bloom-might-contain? f (bloom/filter-hash (.getBytes "key1"))))
      (is (bloom/bloom-might-contain? f (bloom/filter-hash (.getBytes "key2"))))
      (is (bloom/bloom-might-contain? f (bloom/filter-hash (.getBytes "key3")))))))

(deftest test-bloom-filter-encode-decode
  (let [b (bloom/bloom-builder 10)]
    (bloom/bloom-add-key! b (.getBytes "hello"))
    (bloom/bloom-add-key! b (.getBytes "world"))
    (let [f (bloom/bloom-build b)
          encoded (bloom/bloom-encode f)
          decoded (bloom/bloom-decode encoded)]
      (is (bloom/bloom-might-contain? decoded (bloom/filter-hash (.getBytes "hello"))))
      (is (bloom/bloom-might-contain? decoded (bloom/filter-hash (.getBytes "world")))))))

(deftest test-bloom-filter-false-positive-rate
  (let [n 10000
        b (bloom/bloom-builder 10)]
    ;; Add n keys
    (doseq [i (range n)]
      (bloom/bloom-add-key! b (.getBytes (str "key" i))))
    (let [f (bloom/bloom-build b)
          ;; Check all added keys are found
          all-found (every? #(bloom/bloom-might-contain? f (bloom/filter-hash (.getBytes (str "key" %))))
                            (range n))
          ;; Count false positives
          fp-count (count (filter #(bloom/bloom-might-contain? f (bloom/filter-hash (.getBytes (str "other" %))))
                                  (range n)))
          fp-rate (/ (double fp-count) n)]
      (is all-found "All inserted keys should be found")
      (is (< fp-rate 0.02) (str "False positive rate should be < 2%, got " fp-rate)))))
