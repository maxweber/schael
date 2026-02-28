(ns slatedb.types-test
  (:require [clojure.test :refer :all]
            [slatedb.types :as t]))

(deftest test-value-entry
  (let [v (t/value-entry (.getBytes "hello"))]
    (is (= :value (:type v)))
    (is (not (t/tombstone? v)))
    (is (not (t/merge-operand? v)))
    (is (= 5 (t/value-len v)))
    (is (= "hello" (String. ^bytes (t/value-bytes v))))))

(deftest test-tombstone
  (is (= :tombstone (:type t/tombstone)))
  (is (t/tombstone? t/tombstone))
  (is (not (t/merge-operand? t/tombstone)))
  (is (= 0 (t/value-len t/tombstone)))
  (is (nil? (t/value-bytes t/tombstone))))

(deftest test-merge-entry
  (let [v (t/merge-entry (.getBytes "data"))]
    (is (= :merge (:type v)))
    (is (t/merge-operand? v))
    (is (not (t/tombstone? v)))
    (is (= 4 (t/value-len v)))))

(deftest test-row-entry
  (let [e (t/row-entry (.getBytes "key") (t/value-entry (.getBytes "val")) 42)]
    (is (= 42 (:seq e)))
    (is (nil? (:create-ts e)))
    (is (nil? (:expire-ts e))))
  (let [e (t/row-entry (.getBytes "key") (t/value-entry (.getBytes "val")) 1 100 200)]
    (is (= 100 (:create-ts e)))
    (is (= 200 (:expire-ts e)))))
