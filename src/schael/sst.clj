(ns schael.sst
  "SST (Sorted String Table) builder and reader.

   SST file layout:
   +------------------+
   |   Data Blocks    |  compressed blocks, each followed by CRC32
   +------------------+
   |   Filter Block   |  bloom filter + CRC32 (optional)
   +------------------+
   |   Index Block    |  Nippy-encoded block metadata + CRC32
   +------------------+
   |   SST Info       |  Nippy-encoded table metadata + CRC32
   +------------------+
   | Metadata offset  |  u64
   +------------------+
   |     Version      |  u16
   +------------------+"
  (:require [schael.block :as block]
            [schael.bloom :as bloom]
            [schael.types :as t]
            [taoensso.nippy :as nippy])
  (:import [java.nio ByteBuffer ByteOrder]
           [java.util.zip CRC32]))

(def ^:const SST_VERSION (short 1))
(def ^:const FOOTER_SIZE 10) ;; 8 bytes metadata offset + 2 bytes version

;; --- Compression ---

(defn compress-snappy
  "Compress bytes with Snappy."
  ^bytes [^bytes data]
  (org.xerial.snappy.Snappy/compress data))

(defn decompress-snappy
  "Decompress Snappy-compressed bytes."
  ^bytes [^bytes data]
  (org.xerial.snappy.Snappy/uncompress data))

(defn compress-data
  "Compress data with the given codec. Returns raw bytes if codec is nil."
  ^bytes [^bytes data compression]
  (case compression
    :snappy (compress-snappy data)
    nil data
    data))

(defn decompress-data
  "Decompress data with the given codec."
  ^bytes [^bytes data compression]
  (case compression
    :snappy (decompress-snappy data)
    nil data
    data))

;; --- CRC32 ---

(defn crc32
  "Compute CRC32 of a byte array."
  ^long [^bytes data]
  (let [c (CRC32.)]
    (.update c data)
    (.getValue c)))

(defn write-with-crc
  "Write data + CRC32 to a ByteArrayOutputStream. Returns total bytes written."
  ^long [^java.io.ByteArrayOutputStream out ^bytes data]
  (let [checksum (crc32 data)
        buf (ByteBuffer/allocate 4)]
    (.order buf ByteOrder/BIG_ENDIAN)
    (.putInt buf (unchecked-int checksum))
    (.write out data)
    (.write out (.array buf))
    (+ (alength data) 4)))

(defn validate-crc
  "Validate CRC32 on data. Returns data bytes (without checksum) or throws."
  ^bytes [^bytes raw]
  (let [data-len (- (alength raw) 4)
        data (java.util.Arrays/copyOfRange raw 0 data-len)
        buf (ByteBuffer/wrap raw data-len 4)]
    (.order buf ByteOrder/BIG_ENDIAN)
    (let [stored (.getInt buf)
          computed (unchecked-int (crc32 data))]
      (when (not= stored computed)
        (throw (ex-info "CRC32 checksum mismatch"
                        {:stored stored :computed computed})))
      data)))

;; --- SST Info (metadata) ---
;; We use Nippy for serialization, breaking Rust format compatibility.

(defn encode-sst-info
  "Encode SST info to bytes with CRC32."
  ^bytes [info]
  (let [data (nippy/freeze info)
        out (java.io.ByteArrayOutputStream.)]
    (write-with-crc out data)
    (.toByteArray out)))

(defn decode-sst-info
  "Decode SST info from bytes (with CRC32 validation)."
  [^bytes raw]
  (nippy/thaw (validate-crc raw)))

;; --- Index Block ---
;; Index contains block metadata: [{:first-key bytes :offset long} ...]

(defn encode-index
  "Encode index block to bytes with CRC32."
  ^bytes [block-metas compression]
  (let [data (nippy/freeze block-metas)
        compressed (compress-data data compression)
        out (java.io.ByteArrayOutputStream.)]
    (write-with-crc out compressed)
    (.toByteArray out)))

(defn decode-index
  "Decode index block from bytes with CRC32 validation."
  [^bytes raw compression]
  (let [compressed (validate-crc raw)
        data (decompress-data compressed compression)]
    (nippy/thaw data)))

;; --- SST Builder ---

(defn sst-builder
  "Create a new SST builder."
  [{:keys [block-size min-filter-keys filter-bits-per-key compression]
    :or {block-size 4096
         min-filter-keys 0
         filter-bits-per-key 10
         compression nil}}]
  {:block-builder (block/make-block-builder block-size)
   :block-size block-size
   :blocks []             ;; [{:offset long :encoded-bytes bytes :block map} ...]
   :block-metas []        ;; [{:first-key bytes :offset long} ...]
   :current-len 0
   :first-key nil         ;; first key in the SST
   :last-key nil          ;; last key in the SST
   :num-keys 0
   :filter-builder (bloom/bloom-builder filter-bits-per-key)
   :min-filter-keys min-filter-keys
   :compression compression})

(defn- finish-block!
  "Finish the current block and add it to the builder. Returns updated builder."
  [builder]
  (let [bb (:block-builder builder)]
    (if (block/bb-empty? bb)
      builder
      (let [blk (block/bb-build bb)
            encoded-raw (block/encode-block blk)
            compressed (compress-data encoded-raw (:compression builder))
            ;; Write compressed data + CRC32
            out (java.io.ByteArrayOutputStream.)
            total-written (write-with-crc out compressed)
            encoded-bytes (.toByteArray out)
            offset (:current-len builder)
            block-meta {:first-key (:first-key blk) :offset offset}]
        (assoc builder
               :block-builder (block/make-block-builder (:block-size builder))
               :blocks (conj (:blocks builder)
                             {:offset offset
                              :encoded-bytes encoded-bytes
                              :block blk})
               :block-metas (conj (:block-metas builder) block-meta)
               :current-len (+ (:current-len builder) (alength encoded-bytes)))))))

(defn sst-add!
  "Add a RowEntry to the SST builder. Returns updated builder."
  [builder entry]
  (let [bb (:block-builder builder)
        builder (assoc builder :num-keys (inc (:num-keys builder)))
        ;; Add to filter
        _ (bloom/bloom-add-key! (:filter-builder builder) (:key entry))
        ;; Track first/last keys
        builder (if (nil? (:first-key builder))
                  (assoc builder :first-key (:key entry))
                  builder)
        builder (assoc builder :last-key (:key entry))]
    (if (block/bb-would-fit? bb entry)
      (do (block/bb-add! bb entry)
          builder)
      ;; Finish current block and start new one
      (let [builder (finish-block! builder)
            bb (:block-builder builder)]
        (block/bb-add! bb entry)
        builder))))

(defn sst-build
  "Build the SST. Returns {:bytes byte-array :info map :index vec :filter map-or-nil}."
  [builder]
  (let [builder (finish-block! builder)
        out (java.io.ByteArrayOutputStream.)
        ;; Write data blocks
        _ (doseq [{:keys [^bytes encoded-bytes]} (:blocks builder)]
            (.write out encoded-bytes))
        blocks-size (:current-len builder)
        ;; Write filter block (optional)
        filter-offset blocks-size
        [filter-len bloom-filter]
        (if (>= (:num-keys builder) (:min-filter-keys builder))
          (let [filter (bloom/bloom-build (:filter-builder builder))
                encoded-filter (bloom/bloom-encode filter)
                compressed-filter (compress-data encoded-filter (:compression builder))
                fout (java.io.ByteArrayOutputStream.)
                written (write-with-crc fout compressed-filter)]
            (.write out (.toByteArray fout))
            [written filter])
          [0 nil])
        ;; Write index block
        index-offset (+ blocks-size filter-len)
        index-bytes (encode-index (:block-metas builder) (:compression builder))
        index-len (alength index-bytes)
        _ (.write out index-bytes)
        ;; Build SST info
        info {:first-key (:first-key builder)
              :last-key (:last-key builder)
              :index-offset index-offset
              :index-len index-len
              :filter-offset filter-offset
              :filter-len filter-len
              :compression (:compression builder)
              :num-keys (:num-keys builder)}
        ;; Write SST info
        info-bytes (encode-sst-info info)
        meta-offset (+ blocks-size filter-len index-len)
        _ (.write out info-bytes)
        ;; Write footer
        footer (ByteBuffer/allocate FOOTER_SIZE)
        _ (.order footer ByteOrder/BIG_ENDIAN)
        _ (.putLong footer (long meta-offset))
        _ (.putShort footer SST_VERSION)
        _ (.write out (.array footer))]
    {:bytes (.toByteArray out)
     :info info
     :index (:block-metas builder)
     :filter bloom-filter}))

;; --- SST Reader ---

(defn read-sst-footer
  "Read the metadata offset and version from the last 10 bytes of an SST."
  [^bytes sst-bytes]
  (let [len (alength sst-bytes)
        buf (ByteBuffer/wrap sst-bytes (- len FOOTER_SIZE) FOOTER_SIZE)]
    (.order buf ByteOrder/BIG_ENDIAN)
    {:metadata-offset (.getLong buf)
     :version (.getShort buf)}))

(defn read-sst-info
  "Read SST info from SST bytes."
  [^bytes sst-bytes]
  (let [{:keys [metadata-offset]} (read-sst-footer sst-bytes)
        len (alength sst-bytes)
        info-end (- len FOOTER_SIZE)
        info-bytes (java.util.Arrays/copyOfRange sst-bytes
                                                  (int metadata-offset)
                                                  (int info-end))]
    (decode-sst-info info-bytes)))

(defn read-sst-index
  "Read the index block from SST bytes."
  [^bytes sst-bytes info]
  (let [start (int (:index-offset info))
        end (int (+ start (:index-len info)))
        index-bytes (java.util.Arrays/copyOfRange sst-bytes start end)]
    (decode-index index-bytes (:compression info))))

(defn read-sst-filter
  "Read the bloom filter from SST bytes. Returns nil if no filter."
  [^bytes sst-bytes info]
  (when (pos? (:filter-len info))
    (let [start (int (:filter-offset info))
          end (int (+ start (:filter-len info)))
          raw (java.util.Arrays/copyOfRange sst-bytes start end)
          compressed (validate-crc raw)
          decompressed (decompress-data compressed (:compression info))]
      (bloom/bloom-decode decompressed))))

(defn read-sst-block
  "Read and decode a specific data block from SST bytes."
  [^bytes sst-bytes info index block-idx]
  (let [block-meta (nth index block-idx)
        start (long (:offset block-meta))
        end (if (< (inc block-idx) (count index))
              (long (:offset (nth index (inc block-idx))))
              (long (:filter-offset info)))
        raw (java.util.Arrays/copyOfRange sst-bytes (int start) (int end))
        compressed (validate-crc raw)
        decompressed (decompress-data compressed (:compression info))]
    (block/decode-block decompressed)))

(defn read-sst-all-entries
  "Read all entries from an SST. Returns a seq of RowEntry maps in key order."
  [^bytes sst-bytes]
  (let [info (read-sst-info sst-bytes)
        index (read-sst-index sst-bytes info)]
    (mapcat (fn [block-idx]
              (let [blk (read-sst-block sst-bytes info index block-idx)]
                (block/block-entries blk)))
            (range (count index)))))

(defn read-sst-all-entries-reverse
  "Read all entries from an SST in reverse key order."
  [^bytes sst-bytes]
  (let [info (read-sst-info sst-bytes)
        index (read-sst-index sst-bytes info)]
    (mapcat (fn [block-idx]
              (let [blk (read-sst-block sst-bytes info index block-idx)]
                (block/block-entries-reverse blk)))
            (range (dec (count index)) -1 -1))))

(defn find-block-for-key
  "Binary search index to find which block might contain the key.
   Returns block index or -1 if key is before all blocks."
  [index ^bytes key]
  (let [n (count index)
        cmp (fn [^bytes a ^bytes b]
              (let [len (min (alength a) (alength b))]
                (loop [i 0]
                  (if (>= i len)
                    (compare (alength a) (alength b))
                    (let [diff (- (Byte/toUnsignedInt (aget a i))
                                  (Byte/toUnsignedInt (aget b i)))]
                      (if (zero? diff)
                        (recur (inc i))
                        diff))))))]
    ;; Find the last block whose first-key <= key
    (loop [lo 0 hi (dec n) result -1]
      (if (> lo hi)
        result
        (let [mid (+ lo (quot (- hi lo) 2))
              first-key (:first-key (nth index mid))
              c (cmp first-key key)]
          (if (<= c 0)
            (recur (inc mid) hi mid)
            (recur lo (dec mid) result)))))))
