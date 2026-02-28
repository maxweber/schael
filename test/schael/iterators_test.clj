(ns schael.iterators-test
  (:require [clojure.test :refer :all]
            [schael.types :as t]
            [schael.iterators :as iters]))

(defn- entry [key value seq]
  (t/row-entry (.getBytes ^String key) (t/value-entry (.getBytes ^String value)) seq))

(defn- tomb [key seq]
  (t/row-entry (.getBytes ^String key) t/tombstone seq))

(defn- entry-key [e]
  (String. ^bytes (:key e)))

(deftest test-merge-iterator-sorted-order
  (let [s1 [(entry "a" "1" 0) (entry "c" "3" 0) (entry "e" "5" 0)]
        s2 [(entry "b" "2" 0) (entry "d" "4" 0)]
        merged (iters/merge-iter-seq (iters/merge-iterator [s1 s2]))
        keys (mapv entry-key merged)]
    (is (= ["a" "b" "c" "d" "e"] keys))))

(deftest test-merge-iterator-dedup
  (let [s1 [(entry "key" "old" 1)]
        s2 [(entry "key" "new" 5)]
        merged (iters/merge-iter-seq (iters/merge-iterator [s1 s2]))]
    (is (= 1 (count merged)))
    (is (= "new" (String. ^bytes (t/value-bytes (:value (first merged))))))
    (is (= 5 (:seq (first merged))))))

(deftest test-merge-iterator-dedup-multiple-keys
  (let [s1 [(entry "a" "a1" 6) (entry "a" "a0" 5) (entry "c" "use-c" 5)]
        s2 [(entry "c" "bad-c" 1) (entry "x" "use-x" 4)]
        s3 [(entry "b" "b1" 3) (entry "c" "bad-c2" 3) (entry "x" "bad-x" 3)]
        merged (iters/merge-iter-seq (iters/merge-iterator [s1 s2 s3]))
        keys (mapv entry-key merged)]
    (is (= ["a" "b" "c" "x"] keys))
    ;; Verify highest seq wins
    (is (= 6 (:seq (first merged))))
    (is (= "use-c" (String. ^bytes (t/value-bytes (:value (nth merged 2))))))
    (is (= "use-x" (String. ^bytes (t/value-bytes (:value (nth merged 3))))))))

(deftest test-merge-iterator-no-dedup
  (let [s1 [(entry "key" "old" 1)]
        s2 [(entry "key" "new" 5)]
        merged (iters/merge-iter-seq (iters/merge-iterator [s1 s2] {:dedup false}))]
    (is (= 2 (count merged)))
    ;; Higher seq first
    (is (= 5 (:seq (first merged))))
    (is (= 1 (:seq (second merged))))))

(deftest test-merge-iterator-with-tombstone
  (let [s1 [(entry "a" "val-a" 1)]
        s2 [(tomb "a" 5) (entry "b" "val-b" 2)]
        merged (iters/merge-iter-seq (iters/merge-iterator [s1 s2]))]
    ;; Tombstone has higher seq, so it wins for "a"
    (is (= 2 (count merged)))
    (is (t/tombstone? (:value (first merged))))
    (is (= "b" (entry-key (second merged))))))

(deftest test-merge-iterator-empty-sources
  (let [merged (iters/merge-iter-seq (iters/merge-iterator [[] []]))]
    (is (empty? merged))))

(deftest test-seek-iter
  (let [entries [(entry "aa" "1" 0) (entry "bb" "2" 0) (entry "cc" "3" 0) (entry "dd" "4" 0)]
        sought (iters/seek-iter entries (.getBytes "cc"))
        keys (mapv entry-key sought)]
    (is (= ["cc" "dd"] keys))))

;; --- Reverse Merge Iterator Tests ---

(deftest test-reverse-merge-iterator-sorted-order
  (let [;; Sources must be in (key DESC, seq DESC) order
        s1 [(entry "e" "5" 0) (entry "c" "3" 0) (entry "a" "1" 0)]
        s2 [(entry "d" "4" 0) (entry "b" "2" 0)]
        merged (iters/merge-iter-seq
                (iters/merge-iterator [s1 s2] {:dedup true :reverse true}))
        keys (mapv entry-key merged)]
    (is (= ["e" "d" "c" "b" "a"] keys))))

(deftest test-reverse-merge-iterator-dedup
  (let [;; Both sources have "key" but different seq numbers
        s1 [(entry "key" "old" 1)]
        s2 [(entry "key" "new" 5)]
        merged (iters/merge-iter-seq
                (iters/merge-iterator [s1 s2] {:dedup true :reverse true}))]
    (is (= 1 (count merged)))
    (is (= "new" (String. ^bytes (t/value-bytes (:value (first merged))))))
    (is (= 5 (:seq (first merged))))))

(deftest test-reverse-merge-iterator-dedup-multiple-keys
  (let [;; Sources in reverse key order, seq DESC within same key
        s1 [(entry "c" "use-c" 5) (entry "a" "a1" 6)]
        s2 [(entry "x" "use-x" 4) (entry "c" "bad-c" 1)]
        s3 [(entry "x" "bad-x" 3) (entry "c" "bad-c2" 3) (entry "b" "b1" 3)]
        merged (iters/merge-iter-seq
                (iters/merge-iterator [s1 s2 s3] {:dedup true :reverse true}))
        keys (mapv entry-key merged)]
    (is (= ["x" "c" "b" "a"] keys))
    ;; Verify highest seq wins
    (is (= "use-x" (String. ^bytes (t/value-bytes (:value (first merged))))))
    (is (= "use-c" (String. ^bytes (t/value-bytes (:value (second merged))))))))

(deftest test-rseek-iter
  (let [;; Entries in reverse order
        entries [(entry "dd" "4" 0) (entry "cc" "3" 0) (entry "bb" "2" 0) (entry "aa" "1" 0)]
        ;; rseek skips entries with key >= end-key
        sought (iters/rseek-iter entries (.getBytes "cc"))
        keys (mapv entry-key sought)]
    (is (= ["bb" "aa"] keys))))
