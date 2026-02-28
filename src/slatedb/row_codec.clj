(ns slatedb.row-codec
  "V0 binary row encoding/decoding matching SlateDB's on-disk format.

   V0 encoding (non-tombstone):
   | key_prefix_len (u16) | key_suffix_len (u16) | key_suffix | seq (u64) | flags (u8) |
   | [expire_ts (i64)] | [create_ts (i64)] | value_len (u32) | value |

   V0 encoding (tombstone):
   | key_prefix_len (u16) | key_suffix_len (u16) | key_suffix | seq (u64) | flags (u8) |
   | [create_ts (i64)] |"
  (:require [slatedb.types :as t])
  (:import [java.nio ByteBuffer ByteOrder]))

;; Row flags
(def ^:const FLAG_TOMBSTONE     0x01)
(def ^:const FLAG_HAS_EXPIRE_TS 0x02)
(def ^:const FLAG_HAS_CREATE_TS 0x04)
(def ^:const FLAG_MERGE_OPERAND 0x08)
(def ^:const KNOWN_FLAGS        0x0F)

(defn compute-prefix-len
  "Compute the length of the common prefix between two byte arrays."
  ^long [^bytes a ^bytes b]
  (let [limit (min (alength a) (alength b))]
    (loop [i 0]
      (if (or (>= i limit) (not= (aget a i) (aget b i)))
        i
        (recur (inc i))))))

(defn- make-flags
  "Compute flags byte from a row entry's value and timestamps."
  ^long [value create-ts expire-ts]
  (let [f (case (:type value)
            :tombstone FLAG_TOMBSTONE
            :merge     FLAG_MERGE_OPERAND
            :value     0)]
    (cond-> f
      expire-ts (bit-or FLAG_HAS_EXPIRE_TS)
      create-ts (bit-or FLAG_HAS_CREATE_TS))))

(defn encode-row
  "Encode an SstRowEntry to a byte array.
   first-key is the block's first key (byte array) used for prefix compression."
  ^bytes [{:keys [key value seq create-ts expire-ts]} ^bytes first-key]
  (let [^bytes k key
        prefix-len (if (pos? (alength first-key))
                     (compute-prefix-len first-key k)
                     0)
        suffix-len (- (alength k) prefix-len)
        flags (make-flags value create-ts expire-ts)
        is-tombstone (t/tombstone? value)
        val-bytes (t/value-bytes value)
        ;; Calculate size
        size (+ 2 2 suffix-len 8 1  ;; prefix-len, suffix-len, suffix, seq, flags
               (if expire-ts 8 0)
               (if create-ts 8 0)
               (if is-tombstone
                 0
                 (+ 4 (alength ^bytes val-bytes))))
        buf (ByteBuffer/allocate size)]
    (.order buf ByteOrder/BIG_ENDIAN)
    (.putShort buf (short prefix-len))
    (.putShort buf (short suffix-len))
    (.put buf k (int prefix-len) (int suffix-len))
    (.putLong buf (long seq))
    (.put buf (byte flags))
    (when expire-ts (.putLong buf (long expire-ts)))
    (when create-ts (.putLong buf (long create-ts)))
    (when-not is-tombstone
      (.putInt buf (int (alength ^bytes val-bytes)))
      (.put buf ^bytes val-bytes))
    (.array buf)))

(defn decode-row
  "Decode an SstRowEntry from a ByteBuffer. Returns a map with
   :key-prefix-len, :key-suffix, :seq, :value, :create-ts, :expire-ts."
  [^ByteBuffer buf]
  (let [key-prefix-len (.getShort buf)
        key-suffix-len (.getShort buf)
        key-suffix (byte-array key-suffix-len)
        _ (.get buf key-suffix)
        seq-num (.getLong buf)
        flags (Byte/toUnsignedInt (.get buf))
        ;; Validate flags
        _ (when (pos? (bit-and flags (bit-not KNOWN_FLAGS)))
            (throw (ex-info "Invalid row flags" {:flags flags})))
        _ (when (= (bit-and flags (bit-or FLAG_TOMBSTONE FLAG_MERGE_OPERAND))
                   (bit-or FLAG_TOMBSTONE FLAG_MERGE_OPERAND))
            (throw (ex-info "Tombstone and merge operand are mutually exclusive" {:flags flags})))
        is-tombstone (pos? (bit-and flags FLAG_TOMBSTONE))
        is-merge     (pos? (bit-and flags FLAG_MERGE_OPERAND))
        expire-ts (when (pos? (bit-and flags FLAG_HAS_EXPIRE_TS))
                    (.getLong buf))
        create-ts (when (pos? (bit-and flags FLAG_HAS_CREATE_TS))
                    (.getLong buf))
        value (if is-tombstone
                t/tombstone
                (let [val-len (.getInt buf)
                      val-bytes (byte-array val-len)
                      _ (.get buf val-bytes)]
                  (if is-merge
                    (t/merge-entry val-bytes)
                    (t/value-entry val-bytes))))]
    {:key-prefix-len key-prefix-len
     :key-suffix key-suffix
     :seq seq-num
     :value value
     :create-ts create-ts
     :expire-ts expire-ts}))

(defn restore-full-key
  "Restore the full key from a decoded row and the block's first key."
  ^bytes [^bytes first-key ^long prefix-len ^bytes suffix]
  (let [full (byte-array (+ prefix-len (alength suffix)))]
    (System/arraycopy first-key 0 full 0 prefix-len)
    (System/arraycopy suffix 0 full prefix-len (alength suffix))
    full))
