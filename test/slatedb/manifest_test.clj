(ns slatedb.manifest-test
  (:require [clojure.test :refer :all]
            [slatedb.manifest :as manifest]
            [slatedb.store :as store]))

(deftest test-manifest-encode-decode-roundtrip
  (let [m {:l0 [{:id {:type :wal :id 1} :info {:first-key (.getBytes "a")}}]
           :compacted []
           :next-wal-id 2
           :compactor-epoch 0}
        encoded (manifest/encode-manifest m)
        decoded (manifest/decode-manifest encoded)]
    (is (= (:next-wal-id m) (:next-wal-id decoded)))
    (is (= (:compactor-epoch m) (:compactor-epoch decoded)))
    (is (= 1 (count (:l0 decoded))))))

(deftest test-manifest-crc-mismatch
  (let [m (manifest/initial-manifest)
        encoded (manifest/encode-manifest m)
        ;; Corrupt one byte
        _ (aset-byte encoded 5 (unchecked-byte 0xFF))]
    (is (thrown? Exception (manifest/decode-manifest encoded)))))

(deftest test-manifest-init-and-update
  (let [s (store/mem-store)
        [id m] (manifest/init-manifest! s "db")]
    (is (= 0 id))
    (is (= 0 (:next-wal-id m)))

    ;; Update
    (let [[new-id new-m] (manifest/update-manifest! s "db" id
                           #(assoc % :next-wal-id 5))]
      (is (= 1 new-id))
      (is (= 5 (:next-wal-id new-m))))

    ;; Find latest
    (let [[latest-id latest-m] (manifest/find-latest-manifest s "db")]
      (is (= 1 latest-id))
      (is (= 5 (:next-wal-id latest-m))))))

(deftest test-manifest-idempotent-init
  (let [s (store/mem-store)]
    ;; First init creates manifest
    (let [[id1 _] (manifest/init-manifest! s "db")]
      (is (= 0 id1)))
    ;; Second init finds existing
    (let [[id2 _] (manifest/init-manifest! s "db")]
      (is (= 0 id2)))))
