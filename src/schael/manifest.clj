(ns schael.manifest
  "Manifest management for SlateDB.
   The manifest tracks the state of the database:
   - L0 SSTs (WAL SSTs that have been flushed)
   - Compacted sorted runs
   - WAL ID tracking
   - Monotonic manifest IDs for crash recovery

   Serialized using Nippy with CRC32 checksums."
  (:require [schael.store :as store]
            [taoensso.nippy :as nippy])
  (:import [java.nio ByteBuffer ByteOrder]))

(def ^:const MANIFEST_DIR "manifest")

(defn manifest-path
  "Get the path for a manifest with the given ID."
  [root-path ^long id]
  (str root-path "/" MANIFEST_DIR "/" (format "%020d" id) ".manifest"))

(defn initial-manifest
  "Create an initial empty manifest."
  []
  {:l0 []                   ;; [{:id sst-id :info sst-info} ...]
   :compacted []             ;; [{:id run-id :ssts [{:id sst-id :info sst-info} ...]} ...]
   :next-wal-id 0
   :compactor-epoch 0})

(defn- crc32 ^long [^bytes data]
  (let [c (java.util.zip.CRC32.)]
    (.update c data)
    (.getValue c)))

(defn encode-manifest
  "Encode a manifest to bytes with CRC32."
  ^bytes [manifest]
  (let [data (nippy/freeze manifest)
        checksum (crc32 data)
        buf (ByteBuffer/allocate (+ 4 (alength data)))]
    (.order buf ByteOrder/BIG_ENDIAN)
    (.putInt buf (unchecked-int checksum))
    (.put buf data)
    (.array buf)))

(defn decode-manifest
  "Decode a manifest from bytes with CRC32 validation."
  [^bytes raw]
  (let [buf (ByteBuffer/wrap raw)]
    (.order buf ByteOrder/BIG_ENDIAN)
    (let [stored-checksum (.getInt buf)
          data (byte-array (.remaining buf))]
      (.get buf data)
      (let [computed (unchecked-int (crc32 data))]
        (when (not= stored-checksum computed)
          (throw (ex-info "Manifest CRC32 mismatch"
                          {:stored stored-checksum :computed computed})))
        (nippy/thaw data)))))

(defn write-manifest!
  "Write a manifest with the given ID. Returns the manifest ID."
  [object-store root-path ^long id manifest]
  (let [path (manifest-path root-path id)
        data (encode-manifest manifest)]
    (store/put-object object-store path data)
    id))

(defn read-manifest
  "Read a manifest by ID. Returns the manifest map or nil."
  [object-store root-path ^long id]
  (let [path (manifest-path root-path id)]
    (when-let [data (store/get-object object-store path)]
      (decode-manifest data))))

(defn find-latest-manifest
  "Find and read the latest manifest. Returns [id manifest] or nil."
  [object-store root-path]
  (let [prefix (str root-path "/" MANIFEST_DIR "/")
        paths (store/list-prefix object-store prefix)]
    (when (seq paths)
      (let [;; Extract IDs and find the latest
            ids (->> paths
                     (map (fn [p]
                            (try
                              (let [fname (last (clojure.string/split p #"/"))
                                    id-str (clojure.string/replace fname #"\.manifest$" "")]
                                (Long/parseLong id-str))
                              (catch Exception _ nil))))
                     (remove nil?)
                     (sort))]
        (when (seq ids)
          (let [latest-id (last ids)
                manifest (read-manifest object-store root-path latest-id)]
            [latest-id manifest]))))))

(defn update-manifest!
  "Atomically update the manifest. Writes a new manifest with ID = current + 1.
   update-fn takes the current manifest and returns the new manifest.
   Returns [new-id new-manifest]."
  [object-store root-path current-id update-fn]
  (let [current (read-manifest object-store root-path current-id)
        _ (when (nil? current)
            (throw (ex-info "Cannot read manifest for update"
                            {:id current-id :root-path root-path})))
        new-manifest (update-fn current)
        new-id (inc current-id)]
    (write-manifest! object-store root-path new-id new-manifest)
    [new-id new-manifest]))

(defn init-manifest!
  "Initialize a new manifest if none exists. Returns [id manifest]."
  [object-store root-path]
  (if-let [[id manifest] (find-latest-manifest object-store root-path)]
    [id manifest]
    (let [manifest (initial-manifest)
          id 0]
      (write-manifest! object-store root-path id manifest)
      [id manifest])))
