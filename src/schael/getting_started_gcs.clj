(ns schael.getting-started-gcs
  "Try Schael backed by Google Cloud Storage, one form at a time.

   Prerequisites:
   - A GCS bucket you have write access to
   - Application Default Credentials configured, e.g.:
       gcloud auth application-default login"
  (:require [schael.db :as db]
            [schael.store.gcs :as gcs]
            ))

(defn- ba [^String s] (.getBytes s))
(defn- bs [^bytes b] (String. b))

(comment

  ;; 1. Connect to GCS and open a database
  ;;    Replace "my-bucket" with your bucket name.
  ;;    The prefix keeps all Schael data under a path in the bucket.
  (def s (gcs/gcs-store "my-bucket" "schael2/"))
  (def d (db/open-db s "mydb5"))

  ;; 2. Put some keys — these are now durably stored in GCS
  (db/db-put d (ba "name") (ba "Schäl"))
  (db/db-put d (ba "city") (ba "Köln"))
  (db/db-put d (ba "partner") (ba "Tünnes"))

  ;; 3. Read them back
  (bs (db/db-get d (ba "name")))       ;=> "Schäl"
  (bs (db/db-get d (ba "city")))       ;=> "Köln"

  ;; 4. Scan all keys (sorted, ascending)
  (->> (db/db-scan d)
       (mapv (fn [{:keys [key value]}]
               [(bs key) (bs value)])))
  ;=> [["city" "Köln"] ["name" "Schäl"] ["partner" "Tünnes"]]

  ;; 4b. Reverse scan — all keys in descending order
  (->> (db/db-scan d nil nil {:reverse true})
       (mapv (fn [{:keys [key value]}]
               [(bs key) (bs value)])))
  ;=> [["partner" "Tünnes"] ["name" "Schäl"] ["city" "Köln"]]

  ;; 4c. Reverse scan with range [start, end)
  (->> (db/db-scan d (ba "city") (ba "partner") {:reverse true})
       (mapv (fn [{:keys [key value]}]
               [(bs key) (bs value)])))
  ;=> [["name" "Schäl"] ["city" "Köln"]]

  ;; 5. Delete a key
  (db/db-delete d (ba "partner"))
  (db/db-get d (ba "partner"))         ;=> nil

  ;; 6. Close the database
  ;;    This flushes the memtable and writes the manifest to GCS.
  (db/close-db d)

  ;; 7. Reopen from GCS — WAL replay recovers all data
  (def d2 (db/open-db s "mydb5"))

  (bs (db/db-get d2 (ba "name")))      ;=> "Schäl"
  (db/db-get d2 (ba "partner"))        ;=> nil (deleted)

  ;; 8. Clean up
  (db/close-db d2)

  )
