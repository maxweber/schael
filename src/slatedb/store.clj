(ns slatedb.store
  "ObjectStore protocol and local filesystem implementation."
  (:require [clojure.java.io :as io])
  (:import [java.nio.file Files Path Paths StandardOpenOption LinkOption CopyOption]
           [java.nio.file.attribute FileAttribute]
           [java.io ByteArrayOutputStream]))

(defprotocol ObjectStore
  (put-object [store path ^bytes data]
    "Write bytes to the given path. Creates parent dirs as needed.")
  (get-object [store path]
    "Read all bytes from the given path. Returns byte array or nil if not found.")
  (get-range [store path start end]
    "Read a byte range [start, end) from the given path. Returns byte array.")
  (list-prefix [store prefix]
    "List all paths under the given prefix. Returns seq of path strings.")
  (delete-object [store path]
    "Delete the object at the given path.")
  (exists? [store path]
    "Returns true if object exists at the given path."))

;; --- Local Filesystem Implementation ---

(defn- ensure-parent-dirs [^Path p]
  (let [parent (.getParent p)]
    (when (and parent (not (Files/exists parent (into-array LinkOption []))))
      (Files/createDirectories parent (into-array FileAttribute [])))))

(defn- resolve-path ^Path [^Path root ^String rel]
  (.resolve root rel))

(defrecord LocalFSStore [^Path root]
  ObjectStore
  (put-object [_ path data]
    (let [p (resolve-path root path)]
      (ensure-parent-dirs p)
      (Files/write p ^bytes data
                   (into-array StandardOpenOption
                               [StandardOpenOption/CREATE
                                StandardOpenOption/WRITE
                                StandardOpenOption/TRUNCATE_EXISTING]))))

  (get-object [_ path]
    (let [p (resolve-path root path)]
      (when (Files/exists p (into-array LinkOption []))
        (Files/readAllBytes p))))

  (get-range [_ path start end]
    (let [p (resolve-path root path)]
      (with-open [ch (java.nio.channels.FileChannel/open
                       p (into-array StandardOpenOption [StandardOpenOption/READ]))]
        (let [len (- end start)
              buf (java.nio.ByteBuffer/allocate len)]
          (.position ch start)
          (loop []
            (when (.hasRemaining buf)
              (when (pos? (.read ch buf))
                (recur))))
          (.array buf)))))

  (list-prefix [_ prefix]
    (let [dir (resolve-path root prefix)]
      (when (Files/exists dir (into-array LinkOption []))
        (with-open [stream (Files/walk dir Integer/MAX_VALUE (into-array java.nio.file.FileVisitOption []))]
          (->> (iterator-seq (.iterator stream))
               (filter #(Files/isRegularFile % (into-array LinkOption [])))
               (map #(str (.relativize root %)))
               (sort)
               (vec))))))

  (delete-object [_ path]
    (let [p (resolve-path root path)]
      (Files/deleteIfExists p)))

  (exists? [_ path]
    (let [p (resolve-path root path)]
      (Files/exists p (into-array LinkOption [])))))

(defn local-fs-store
  "Create a LocalFSStore rooted at the given directory path string."
  [dir]
  (let [root (Paths/get dir (into-array String []))]
    (ensure-parent-dirs (.resolve root "dummy"))
    (->LocalFSStore root)))

;; --- In-Memory Store (for testing) ---

(defrecord MemStore [state]
  ObjectStore
  (put-object [_ path data]
    (swap! state assoc path (bytes data)))

  (get-object [_ path]
    (get @state path))

  (get-range [_ path start end]
    (when-let [^bytes data (get @state path)]
      (java.util.Arrays/copyOfRange data (int start) (int end))))

  (list-prefix [_ prefix]
    (->> (keys @state)
         (filter #(.startsWith ^String % prefix))
         (sort)
         (vec)))

  (delete-object [_ path]
    (swap! state dissoc path))

  (exists? [_ path]
    (contains? @state path)))

(defn mem-store
  "Create an in-memory ObjectStore (for testing)."
  []
  (->MemStore (atom {})))
