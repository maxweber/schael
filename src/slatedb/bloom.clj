(ns slatedb.bloom
  "Bloom filter using SipHash-1-3 with enhanced double hashing probes.
   Compatible with SlateDB's Rust implementation."
  (:import [java.nio ByteBuffer ByteOrder]))

;; --- SipHash-1-3 Implementation ---
;; SlateDB uses siphasher crate's SipHasher13 with default keys (0, 0).

(defn- long-rotl ^long [^long v ^long n]
  (bit-or (Long/remainderUnsigned (bit-shift-left v (int n)) Long/MIN_VALUE)
          (Long/remainderUnsigned (unsigned-bit-shift-right v (int (- 64 n))) Long/MIN_VALUE)))

;; Simplified: use the siphasher convention. Default key k0=0, k1=0.
;; SipHash-1-3: 1 round per message block, 3 finalization rounds.

(defn- sip-round [^long v0 ^long v1 ^long v2 ^long v3]
  (let [v0 (unchecked-add v0 v1)
        v1 (Long/rotateLeft v1 13)
        v1 (bit-xor v1 v0)
        v0 (Long/rotateLeft v0 32)
        v2 (unchecked-add v2 v3)
        v3 (Long/rotateLeft v3 16)
        v3 (bit-xor v3 v2)
        v0 (unchecked-add v0 v3)
        v3 (Long/rotateLeft v3 21)
        v3 (bit-xor v3 v0)
        v2 (unchecked-add v2 v1)
        v1 (Long/rotateLeft v1 17)
        v1 (bit-xor v1 v2)
        v2 (Long/rotateLeft v2 32)]
    [v0 v1 v2 v3]))

(defn sip-hash-1-3
  "Compute SipHash-1-3 of a byte array with keys k0=0, k1=0."
  ^long [^bytes data]
  (let [len (alength data)
        ;; Initial state with k0=0, k1=0
        iv0 (long 0x736f6d6570736575)
        iv1 (long 0x646f72616e646f6d)
        iv2 (long 0x6c7967656e657261)
        iv3 (long 0x7465646279746573)
        v0 (atom iv0) v1 (atom iv1) v2 (atom iv2) v3 (atom iv3)
        buf (ByteBuffer/wrap data)
        _ (.order buf ByteOrder/LITTLE_ENDIAN)
        blocks (quot len 8)
        ;; Process 8-byte blocks
        _ (dotimes [_ blocks]
            (let [m (.getLong buf)
                  _ (reset! v3 (bit-xor @v3 m))
                  ;; 1 round (SipHash-1-3)
                  [nv0 nv1 nv2 nv3] (sip-round @v0 @v1 @v2 @v3)]
              (reset! v0 nv0) (reset! v1 nv1) (reset! v2 nv2) (reset! v3 nv3)
              (reset! v0 (bit-xor @v0 m))))
        ;; Process remaining bytes
        remaining (rem len 8)
        last-block (loop [b (long (bit-shift-left (long len) 56))
                          i 0]
                     (if (>= i remaining)
                       b
                       (let [pos (+ (* blocks 8) i)
                             byte-val (Byte/toUnsignedLong (aget data pos))]
                         (recur (bit-or b (bit-shift-left byte-val (* i 8)))
                                (inc i)))))
        _ (reset! v3 (bit-xor @v3 last-block))
        [nv0 nv1 nv2 nv3] (sip-round @v0 @v1 @v2 @v3)
        _ (reset! v0 nv0) _ (reset! v1 nv1) _ (reset! v2 nv2) _ (reset! v3 nv3)
        _ (reset! v0 (bit-xor @v0 last-block))
        ;; Finalization: 3 rounds
        _ (reset! v2 (bit-xor @v2 0xff))
        [nv0 nv1 nv2 nv3] (sip-round @v0 @v1 @v2 @v3)
        _ (reset! v0 nv0) _ (reset! v1 nv1) _ (reset! v2 nv2) _ (reset! v3 nv3)
        [nv0 nv1 nv2 nv3] (sip-round @v0 @v1 @v2 @v3)
        _ (reset! v0 nv0) _ (reset! v1 nv1) _ (reset! v2 nv2) _ (reset! v3 nv3)
        [nv0 nv1 nv2 nv3] (sip-round @v0 @v1 @v2 @v3)]
    (bit-xor nv0 (bit-xor nv1 (bit-xor nv2 nv3)))))

(defn filter-hash
  "Hash a key for the bloom filter."
  ^long [^bytes key]
  (sip-hash-1-3 key))

;; --- Bloom Filter ---

(defn optimal-num-probes
  "Compute optimal number of probes: bits_per_key * ln(2)."
  ^long [^long bits-per-key]
  (long (* bits-per-key 0.69)))

(defn- probes-for-key
  "Enhanced double hashing probe positions."
  [^long key-hash ^long num-probes ^long filter-bits]
  (let [h (rem (bit-and key-hash 0xFFFFFFFF) filter-bits)
        delta (rem (unsigned-bit-shift-right key-hash 32) filter-bits)]
    (loop [i 0, h h, delta delta, result (transient [])]
      (if (>= i num-probes)
        (persistent! result)
        (let [new-delta (rem (+ delta i) filter-bits)
              new-result (conj! result (int h))
              new-h (rem (+ h new-delta) filter-bits)]
          (recur (inc i) new-h new-delta new-result))))))

(defn- set-bit! [^bytes buf ^long bit]
  (let [byte-idx (quot bit 8)
        bit-idx (rem bit 8)]
    (aset-byte buf byte-idx (unchecked-byte (bit-or (Byte/toUnsignedInt (aget buf byte-idx))
                                                     (bit-shift-left 1 bit-idx))))))

(defn- check-bit [^bytes buf ^long bit]
  (let [byte-idx (quot bit 8)
        bit-idx (rem bit 8)]
    (pos? (bit-and (Byte/toUnsignedInt (aget buf byte-idx))
                   (bit-shift-left 1 bit-idx)))))

(defn bloom-builder
  "Create a bloom filter builder."
  [bits-per-key]
  {:bits-per-key bits-per-key
   :key-hashes (java.util.ArrayList.)})

(defn bloom-add-key!
  "Add a key to the bloom filter builder."
  [builder ^bytes key]
  (.add ^java.util.ArrayList (:key-hashes builder) (filter-hash key))
  builder)

(defn bloom-build
  "Build the bloom filter. Returns {:num-probes int :buffer bytes}."
  [{:keys [bits-per-key ^java.util.ArrayList key-hashes]}]
  (let [num-keys (.size key-hashes)
        num-probes (optimal-num-probes bits-per-key)
        filter-bits (* num-keys bits-per-key)
        filter-bytes (int (Math/ceil (/ filter-bits 8.0)))
        buffer (byte-array (max 1 filter-bytes))
        filter-bits-actual (* filter-bytes 8)]
    (doseq [i (range num-keys)]
      (let [kh (.get key-hashes i)
            probes (probes-for-key kh num-probes filter-bits-actual)]
        (doseq [p probes]
          (set-bit! buffer p))))
    {:num-probes num-probes :buffer buffer}))

(defn bloom-might-contain?
  "Check if a bloom filter might contain a key hash."
  [{:keys [num-probes ^bytes buffer]} ^long hash]
  (let [filter-bits (* (alength buffer) 8)
        probes (probes-for-key hash num-probes filter-bits)]
    (every? #(check-bit buffer %) probes)))

(defn bloom-encode
  "Encode a bloom filter to bytes: | num_probes (u16) | filter_bytes |"
  ^bytes [{:keys [num-probes ^bytes buffer]}]
  (let [buf (ByteBuffer/allocate (+ 2 (alength buffer)))]
    (.order buf ByteOrder/BIG_ENDIAN)
    (.putShort buf (short num-probes))
    (.put buf buffer)
    (.array buf)))

(defn bloom-decode
  "Decode a bloom filter from bytes."
  [^bytes data]
  (let [buf (ByteBuffer/wrap data)]
    (.order buf ByteOrder/BIG_ENDIAN)
    (let [num-probes (Short/toUnsignedInt (.getShort buf))
          buffer (byte-array (.remaining buf))]
      (.get buf buffer)
      {:num-probes num-probes :buffer buffer})))
