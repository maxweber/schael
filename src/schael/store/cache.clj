(ns schael.store.cache
  "CachedObjectStore — wraps a remote ObjectStore with a local disk cache."
  (:require [schael.store :as store])
  (:import [java.nio.file Files Path Paths StandardOpenOption LinkOption]
           [java.nio.file.attribute FileAttribute FileTime]
           [java.util.concurrent.locks ReentrantLock]))

;; --- Cache helpers ---

(defn- cache-path
  "Resolve an object path to a local file path under cache-root."
  ^Path [^Path cache-root ^String object-path]
  (.resolve cache-root object-path))

(defn- ensure-parent-dirs [^Path p]
  (let [parent (.getParent p)]
    (when (and parent (not (Files/exists parent (into-array LinkOption []))))
      (Files/createDirectories parent (into-array FileAttribute [])))))

(defn- touch-mtime!
  "Update the modification time of a cached file to now (for LRU ordering)."
  [^Path p]
  (try
    (Files/setLastModifiedTime
     p (FileTime/fromMillis (System/currentTimeMillis)))
    (catch Exception _)))

(defn- cache-get
  "Read bytes from local cache. Returns byte array or nil on miss.
   Touches mtime on hit for LRU."
  [^Path cache-root ^String object-path]
  (let [p (cache-path cache-root object-path)]
    (when (Files/exists p (into-array LinkOption []))
      (let [data (Files/readAllBytes p)]
        (touch-mtime! p)
        data))))

(defn- cache-put!
  "Write bytes to local cache."
  [^Path cache-root ^String object-path ^bytes data]
  (let [p (cache-path cache-root object-path)]
    (ensure-parent-dirs p)
    (Files/write p data
                 (into-array StandardOpenOption
                             [StandardOpenOption/CREATE
                              StandardOpenOption/WRITE
                              StandardOpenOption/TRUNCATE_EXISTING]))))

(defn- cache-delete!
  "Remove a file from the local cache."
  [^Path cache-root ^String object-path]
  (let [p (cache-path cache-root object-path)]
    (Files/deleteIfExists p)))

;; --- Eviction ---

(defn- walk-cache-files
  "Walk the cache directory and return a seq of [Path size mtime] tuples.
   Tolerates files disappearing during the walk (concurrent deletes)."
  [^Path cache-root]
  (when (Files/exists cache-root (into-array LinkOption []))
    (let [result (java.util.ArrayList.)]
      (try
        (Files/walkFileTree
         cache-root
         (reify java.nio.file.FileVisitor
           (preVisitDirectory [_ _ _] java.nio.file.FileVisitResult/CONTINUE)
           (visitFile [_ path attrs]
             (.add result [path
                           (.size ^java.nio.file.attribute.BasicFileAttributes attrs)
                           (.toMillis (.lastModifiedTime ^java.nio.file.attribute.BasicFileAttributes attrs))])
             java.nio.file.FileVisitResult/CONTINUE)
           (visitFileFailed [_ _ _] java.nio.file.FileVisitResult/CONTINUE)
           (postVisitDirectory [_ _ _] java.nio.file.FileVisitResult/CONTINUE)))
        (catch Exception _))
      (vec result))))

(defn evict!
  "Delete oldest-mtime files until total cache size is within max-bytes."
  [^Path cache-root ^long max-bytes]
  (let [files (walk-cache-files cache-root)]
    (when (seq files)
      (let [total (reduce + 0 (map second files))]
        (when (> total max-bytes)
          (let [sorted (sort-by #(nth % 2) files)] ;; oldest mtime first
            (loop [remaining total
                   [f & more] sorted]
              (when (and f (> remaining max-bytes))
                (let [[^Path p size _] f]
                  (Files/deleteIfExists p)
                  (recur (- remaining (long size)) more))))))))))

(defn- maybe-evict!
  "Trigger eviction on a virtual thread, guarded by tryLock so only one runs."
  [^Path cache-root ^long max-bytes ^ReentrantLock evict-lock]
  (Thread/startVirtualThread
   (fn []
     (when (.tryLock evict-lock)
       (try
         (evict! cache-root max-bytes)
         (finally
           (.unlock evict-lock)))))))

;; --- CachedObjectStore ---

(defrecord CachedObjectStore [remote ^Path cache-root ^long max-bytes ^ReentrantLock evict-lock]
  store/ObjectStore

  (get-object [_ path]
    (if-let [data (cache-get cache-root path)]
      data
      (when-let [data (store/get-object remote path)]
        (cache-put! cache-root path data)
        (maybe-evict! cache-root max-bytes evict-lock)
        data)))

  (get-range [_ path start end]
    (let [cached (cache-get cache-root path)]
      (if cached
        (java.util.Arrays/copyOfRange ^bytes cached (int start) (int end))
        (when-let [full (store/get-object remote path)]
          (cache-put! cache-root path full)
          (maybe-evict! cache-root max-bytes evict-lock)
          (java.util.Arrays/copyOfRange ^bytes full (int start) (int end))))))

  (put-object [_ path data]
    (store/put-object remote path data)
    (cache-put! cache-root path data)
    (maybe-evict! cache-root max-bytes evict-lock))

  (delete-object [_ path]
    (store/delete-object remote path)
    (cache-delete! cache-root path))

  (list-prefix [_ prefix]
    (store/list-prefix remote prefix))

  (exists? [_ path]
    (store/exists? remote path)))

(defn cached-object-store
  "Wrap a remote ObjectStore with a local disk cache.
   opts:
     :cache-dir       - local directory path string (required)
     :max-cache-bytes - max cache size in bytes (default 16 GB)"
  [remote {:keys [cache-dir max-cache-bytes]
           :or   {max-cache-bytes (* 16 1024 1024 1024)}}]
  (let [root (Paths/get ^String cache-dir (into-array String []))]
    (when-not (Files/exists root (into-array LinkOption []))
      (Files/createDirectories root (into-array FileAttribute [])))
    (->CachedObjectStore remote root (long max-cache-bytes) (ReentrantLock.))))
