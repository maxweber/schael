(ns slatedb.store-test
  (:require [clojure.test :refer :all]
            [slatedb.store :as store]))

(deftest test-mem-store
  (let [s (store/mem-store)]
    (testing "put and get"
      (store/put-object s "test/file.txt" (.getBytes "hello"))
      (is (= "hello" (String. ^bytes (store/get-object s "test/file.txt")))))

    (testing "get-range"
      (let [data (.getBytes "0123456789")]
        (store/put-object s "range.txt" data)
        (is (= "345" (String. ^bytes (store/get-range s "range.txt" 3 6))))))

    (testing "list-prefix"
      (store/put-object s "dir/a.txt" (.getBytes "a"))
      (store/put-object s "dir/b.txt" (.getBytes "b"))
      (store/put-object s "other/c.txt" (.getBytes "c"))
      (is (= ["dir/a.txt" "dir/b.txt"] (store/list-prefix s "dir/"))))

    (testing "exists?"
      (is (store/exists? s "test/file.txt"))
      (is (not (store/exists? s "nonexistent"))))

    (testing "delete"
      (store/delete-object s "test/file.txt")
      (is (not (store/exists? s "test/file.txt"))))))

(deftest test-local-fs-store
  (let [dir (str "/tmp/slatedb-store-test-" (System/currentTimeMillis))
        s (store/local-fs-store dir)]
    (try
      (testing "put and get"
        (store/put-object s "test/file.txt" (.getBytes "hello"))
        (is (= "hello" (String. ^bytes (store/get-object s "test/file.txt")))))

      (testing "get-range"
        (let [data (.getBytes "0123456789")]
          (store/put-object s "range.txt" data)
          (is (= "345" (String. ^bytes (store/get-range s "range.txt" 3 6))))))

      (testing "list-prefix"
        (store/put-object s "dir/a.txt" (.getBytes "a"))
        (store/put-object s "dir/b.txt" (.getBytes "b"))
        (is (= 2 (count (store/list-prefix s "dir/")))))

      (testing "exists?"
        (is (store/exists? s "test/file.txt"))
        (is (not (store/exists? s "nonexistent"))))

      (testing "delete"
        (store/delete-object s "test/file.txt")
        (is (not (store/exists? s "test/file.txt"))))

      (finally
        ;; Cleanup
        (let [walk (fn walk [f]
                     (when (.isDirectory f)
                       (doseq [child (.listFiles f)]
                         (walk child)))
                     (.delete f))]
          (walk (java.io.File. dir)))))))
