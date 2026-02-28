(ns schael.store.gcs
  "Google Cloud Storage implementation of the ObjectStore protocol."
  (:require [schael.store :as store])
  (:import [com.google.cloud.storage Storage StorageOptions BlobId BlobInfo
            Storage$BlobListOption Storage$BlobTargetOption
            Storage$BlobGetOption Blob$BlobSourceOption]
           [com.google.cloud.storage Blob]
           [java.nio ByteBuffer]
           [java.nio.channels ReadableByteChannel]))

(defn- gcs-storage
  "Get a GCS Storage client."
  ^Storage []
  (.getService (StorageOptions/getDefaultInstance)))

(def ^:private no-get-opts (into-array Storage$BlobGetOption []))
(def ^:private no-src-opts (into-array Blob$BlobSourceOption []))
(def ^:private no-tgt-opts (into-array Storage$BlobTargetOption []))

(defrecord GCSStore [^Storage storage ^String bucket ^String prefix]
  store/ObjectStore
  (put-object [_ path data]
    (let [full-path (str prefix path)
          ^BlobId blob-id (BlobId/of bucket full-path)
          ^BlobInfo blob-info (-> (BlobInfo/newBuilder blob-id) .build)]
      (.create storage blob-info ^bytes data no-tgt-opts)))

  (get-object [_ path]
    (let [full-path (str prefix path)
          ^BlobId blob-id (BlobId/of bucket full-path)]
      (when-let [^Blob blob (.get storage blob-id no-get-opts)]
        (.getContent blob no-src-opts))))

  (get-range [_ path start end]
    (let [full-path (str prefix path)
          ^BlobId blob-id (BlobId/of bucket full-path)]
      (when-let [^Blob blob (.get storage blob-id no-get-opts)]
        (let [^ReadableByteChannel reader (.reader blob no-src-opts)
              len (- (long end) (long start))
              ^ByteBuffer buf (ByteBuffer/allocate len)]
          (.seek reader (long start))
          (loop []
            (when (.hasRemaining buf)
              (when (pos? (.read reader buf))
                (recur))))
          (.array buf)))))

  (list-prefix [_ path-prefix]
    (let [full-prefix (str prefix path-prefix)
          options (into-array Storage$BlobListOption
                              [(Storage$BlobListOption/prefix full-prefix)])]
      (->> (.list storage bucket options)
           .iterateAll
           (map (fn [^Blob blob]
                  (let [name (.getName (.getBlobId blob))]
                    (subs name (count prefix)))))
           (sort)
           (vec))))

  (delete-object [_ path]
    (let [full-path (str prefix path)
          ^BlobId blob-id (BlobId/of bucket full-path)]
      (.delete storage blob-id)))

  (exists? [_ path]
    (let [full-path (str prefix path)
          ^BlobId blob-id (BlobId/of bucket full-path)]
      (some? (.get storage blob-id no-get-opts)))))

(defn gcs-store
  "Create a GCS ObjectStore.
   bucket: GCS bucket name
   prefix: optional path prefix within the bucket (e.g. \"schael/\")"
  ([bucket]
   (gcs-store bucket ""))
  ([bucket prefix]
   (->GCSStore (gcs-storage) bucket prefix)))
