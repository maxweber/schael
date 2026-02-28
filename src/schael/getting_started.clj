(ns schael.getting-started
  "Try Schael one form at a time in your REPL."
  (:require [schael.db :as db]
            [schael.store :as store]
            [schael.types :as t]))

(defn- ba [^String s] (.getBytes s))
(defn- bs [^bytes b] (String. b))

(comment

  ;; 1. Open an in-memory database
  (def s (store/mem-store))
  (def d (db/open-db s "mydb" {:wal-flush-bytes 512
                               :flush-poll-ms 50
                               :compaction-poll-ms 60000}))

  ;; 2. Put some keys
  (db/db-put d (ba "name") (ba "Schäl"))
  (db/db-put d (ba "city") (ba "Köln"))
  (db/db-put d (ba "partner") (ba "Tünnes"))

  ;; 3. Get a single key
  (bs (db/db-get d (ba "name")))        ;=> "Schäl"
  (bs (db/db-get d (ba "city")))        ;=> "Köln"
  (db/db-get d (ba "nonexistent"))      ;=> nil

  ;; 4. Overwrite a key
  (db/db-put d (ba "city") (ba "Cologne"))
  (bs (db/db-get d (ba "city")))        ;=> "Cologne"

  ;; 5. Delete a key
  (db/db-delete d (ba "partner"))
  (db/db-get d (ba "partner"))          ;=> nil

  ;; 6. Scan all keys (sorted)
  (->> (db/db-scan d)
       (mapv (fn [{:keys [key value]}]
               [(bs key) (bs value)])))
                                        ;=> [["city" "Cologne"] ["name" "Schäl"]]

  ;; 7. Scan a range [start, end)
  (db/db-put d (ba "a") (ba "1"))
  (db/db-put d (ba "b") (ba "2"))
  (db/db-put d (ba "c") (ba "3"))
  (db/db-put d (ba "d") (ba "4"))

  (->> (db/db-scan d (ba "b") (ba "d"))
       (mapv (fn [{:keys [key value]}]
               [(bs key) (bs value)])))
                                        ;=> [["b" "2"] ["c" "3"]]

  ;; 8. Write a batch atomically
  (db/db-write-batch d
                     [(t/row-entry (ba "x") (t/value-entry (ba "10")) 0)
                      (t/row-entry (ba "y") (t/value-entry (ba "20")) 0)
                      (t/row-entry (ba "z") (t/value-entry (ba "30")) 0)])

  (bs (db/db-get d (ba "y")))           ;=> "20"

  ;; 9. Close, reopen, and verify data survived
  (db/close-db d)

  (def d2 (db/open-db s "mydb" {:wal-flush-bytes 512
                                :flush-poll-ms 50
                                :compaction-poll-ms 60000}))

  (bs (db/db-get d2 (ba "name")))       ;=> "Schäl"
  (bs (db/db-get d2 (ba "x")))          ;=> "10"
  (db/db-get d2 (ba "partner"))         ;=> nil (deleted)

  ;; 10. Clean up
  (db/close-db d2)

  )
