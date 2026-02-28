(ns schael.memtable-test
  (:require [clojure.test :refer :all]
            [schael.types :as t]
            [schael.memtable :as mt]))

(deftest test-memtable-put-get
  (let [m (mt/create-memtable)]
    (mt/mt-put! m (t/row-entry (.getBytes "hello") (t/value-entry (.getBytes "world")) 1))
    (mt/mt-put! m (t/row-entry (.getBytes "foo") (t/value-entry (.getBytes "bar")) 2))
    (let [e (mt/mt-get m (.getBytes "hello"))]
      (is (some? e))
      (is (= "world" (String. ^bytes (t/value-bytes (:value e))))))
    (is (nil? (mt/mt-get m (.getBytes "nonexistent"))))))

(deftest test-memtable-overwrite
  (let [m (mt/create-memtable)]
    (mt/mt-put! m (t/row-entry (.getBytes "key") (t/value-entry (.getBytes "old")) 1))
    (mt/mt-put! m (t/row-entry (.getBytes "key") (t/value-entry (.getBytes "new")) 2))
    ;; Should get the newer version (higher seq)
    (let [e (mt/mt-get m (.getBytes "key"))]
      (is (= 2 (:seq e)))
      (is (= "new" (String. ^bytes (t/value-bytes (:value e))))))))

(deftest test-memtable-entries-sorted
  (let [m (mt/create-memtable)]
    (mt/mt-put! m (t/row-entry (.getBytes "charlie") (t/value-entry (.getBytes "3")) 3))
    (mt/mt-put! m (t/row-entry (.getBytes "alpha") (t/value-entry (.getBytes "1")) 1))
    (mt/mt-put! m (t/row-entry (.getBytes "bravo") (t/value-entry (.getBytes "2")) 2))
    (let [entries (mt/mt-entries m)
          keys (mapv #(String. ^bytes (:key %)) entries)]
      (is (= ["alpha" "bravo" "charlie"] keys)))))

(deftest test-memtable-entries-from
  (let [m (mt/create-memtable)]
    (mt/mt-put! m (t/row-entry (.getBytes "a") (t/value-entry (.getBytes "1")) 1))
    (mt/mt-put! m (t/row-entry (.getBytes "b") (t/value-entry (.getBytes "2")) 2))
    (mt/mt-put! m (t/row-entry (.getBytes "c") (t/value-entry (.getBytes "3")) 3))
    (mt/mt-put! m (t/row-entry (.getBytes "d") (t/value-entry (.getBytes "4")) 4))
    (let [entries (mt/mt-entries-from m (.getBytes "c"))
          keys (mapv #(String. ^bytes (:key %)) entries)]
      (is (= ["c" "d"] keys)))))

(deftest test-memtable-size
  (let [m (mt/create-memtable)]
    (is (zero? (mt/mt-size m)))
    (mt/mt-put! m (t/row-entry (.getBytes "key") (t/value-entry (.getBytes "value")) 1))
    (is (pos? (mt/mt-size m)))))

(deftest test-memtable-tombstone
  (let [m (mt/create-memtable)]
    (mt/mt-put! m (t/row-entry (.getBytes "key") (t/value-entry (.getBytes "val")) 1))
    (mt/mt-put! m (t/row-entry (.getBytes "key") t/tombstone 2))
    (let [e (mt/mt-get m (.getBytes "key"))]
      (is (t/tombstone? (:value e))))))

;; --- Reverse Iteration Tests ---

(deftest test-memtable-entries-reverse
  (let [m (mt/create-memtable)]
    (mt/mt-put! m (t/row-entry (.getBytes "charlie") (t/value-entry (.getBytes "3")) 3))
    (mt/mt-put! m (t/row-entry (.getBytes "alpha") (t/value-entry (.getBytes "1")) 1))
    (mt/mt-put! m (t/row-entry (.getBytes "bravo") (t/value-entry (.getBytes "2")) 2))
    (let [entries (mt/mt-entries-reverse m)
          keys (mapv #(String. ^bytes (:key %)) entries)]
      (is (= ["charlie" "bravo" "alpha"] keys)))))

(deftest test-memtable-entries-reverse-dedup-ordering
  ;; Multiple seq values for same key: reverse should still have highest-seq first
  (let [m (mt/create-memtable)]
    (mt/mt-put! m (t/row-entry (.getBytes "key") (t/value-entry (.getBytes "old")) 1))
    (mt/mt-put! m (t/row-entry (.getBytes "key") (t/value-entry (.getBytes "new")) 5))
    (mt/mt-put! m (t/row-entry (.getBytes "key") (t/value-entry (.getBytes "mid")) 3))
    (let [entries (mt/mt-entries-reverse m)]
      ;; All 3 entries for "key", highest seq first
      (is (= 3 (count entries)))
      (is (= [5 3 1] (mapv :seq entries))))))

(deftest test-memtable-entries-to-reverse
  (let [m (mt/create-memtable)]
    (mt/mt-put! m (t/row-entry (.getBytes "a") (t/value-entry (.getBytes "1")) 1))
    (mt/mt-put! m (t/row-entry (.getBytes "b") (t/value-entry (.getBytes "2")) 2))
    (mt/mt-put! m (t/row-entry (.getBytes "c") (t/value-entry (.getBytes "3")) 3))
    (mt/mt-put! m (t/row-entry (.getBytes "d") (t/value-entry (.getBytes "4")) 4))
    ;; Get entries with key < "c", in reverse order
    (let [entries (mt/mt-entries-to-reverse m (.getBytes "c"))
          keys (mapv #(String. ^bytes (:key %)) entries)]
      (is (= ["b" "a"] keys)))))
