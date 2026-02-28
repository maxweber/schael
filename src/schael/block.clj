(ns schael.block
  "Block V1 encode/decode with prefix compression.

   Block layout:
   +--------+--------+-----+--------+------------+
   | entry0 | entry1 | ... | offset | entry_count|
   +--------+--------+-----+--------+------------+
                               u16 each   u16

   Each entry is encoded using the row codec V0 format with prefix
   compression relative to the block's first key."
  (:require [schael.row-codec :as codec]
            [schael.types :as t])
  (:import [java.nio ByteBuffer ByteOrder]))

;; --- Block Builder (mutable, atom-based) ---

(defn make-block-builder
  "Create a new mutable block builder."
  [block-size]
  {:data (java.io.ByteArrayOutputStream.)
   :offsets (java.util.ArrayList.)
   :block-size (long block-size)
   :first-key (atom (byte-array 0))})

(defn bb-empty?
  "True if the block builder has no entries."
  [bb]
  (zero? (.size ^java.util.ArrayList (:offsets bb))))

(defn bb-current-size
  "Current encoded size of a block builder."
  ^long [bb]
  (+ (.size ^java.io.ByteArrayOutputStream (:data bb))
     (* (.size ^java.util.ArrayList (:offsets bb)) 2)
     2))

(defn bb-would-fit?
  "Check if an entry would fit. Empty blocks always accept."
  [bb entry]
  (or (bb-empty? bb)
      (let [^bytes fk @(:first-key bb)
            prefix-len (if (pos? (alength fk))
                         (codec/compute-prefix-len fk ^bytes (:key entry))
                         0)
            suffix-len (- (alength ^bytes (:key entry)) prefix-len)
            v (:value entry)
            entry-sz (+ 2 2 suffix-len 8 1
                        (if (:expire-ts entry) 8 0)
                        (if (:create-ts entry) 8 0)
                        (if (t/tombstone? v) 0 (+ 4 (t/value-len v))))]
        (<= (+ (bb-current-size bb) entry-sz 2) (:block-size bb)))))

(defn bb-add!
  "Add entry to block builder. Returns true if added, false if no room."
  [bb entry]
  (when (zero? (alength ^bytes (:key entry)))
    (throw (ex-info "Empty key" {})))
  (if-not (bb-would-fit? bb entry)
    false
    (let [^java.io.ByteArrayOutputStream data (:data bb)
          ^java.util.ArrayList offsets (:offsets bb)
          ^bytes fk @(:first-key bb)
          encoded (codec/encode-row entry fk)]
      (.add offsets (int (.size data)))
      (.write data encoded)
      (when (zero? (alength fk))
        (let [^bytes k (:key entry)
              copy (byte-array (alength k))]
          (System/arraycopy k 0 copy 0 (alength k))
          (reset! (:first-key bb) copy)))
      true)))

(defn bb-first-key
  "Get the first key in the block builder."
  ^bytes [bb]
  @(:first-key bb))

(defn bb-build
  "Build the block. Returns {:data bytes :offsets [int ...] :first-key bytes}."
  [bb]
  (when (bb-empty? bb)
    (throw (ex-info "Empty block" {})))
  (let [^java.io.ByteArrayOutputStream data (:data bb)
        ^java.util.ArrayList offsets (:offsets bb)]
    {:data (.toByteArray data)
     :offsets (vec offsets)
     :first-key (byte-array ^bytes @(:first-key bb))}))

;; --- Block Encoding/Decoding ---

(defn encode-block
  "Encode a block map {:data bytes :offsets [int...]} to a byte array."
  ^bytes [{:keys [^bytes data offsets]}]
  (let [n (count offsets)
        buf (ByteBuffer/allocate (+ (alength data) (* n 2) 2))]
    (.order buf ByteOrder/BIG_ENDIAN)
    (.put buf data)
    (doseq [off offsets]
      (.putShort buf (short off)))
    (.putShort buf (short n))
    (.array buf)))

(defn decode-block
  "Decode a byte array into a block map {:data bytes :offsets [int...]}."
  [^bytes raw]
  (let [buf (ByteBuffer/wrap raw)
        _ (.order buf ByteOrder/BIG_ENDIAN)
        total (alength raw)
        ;; Read entry count from end
        _ (.position buf (- total 2))
        n (Short/toUnsignedInt (.getShort buf))
        ;; Read offsets
        offsets-start (- total 2 (* n 2))
        _ (.position buf (int offsets-start))
        offsets (vec (repeatedly n #(Short/toUnsignedInt (.getShort buf))))
        ;; Data is everything before offsets
        data (byte-array offsets-start)]
    (System/arraycopy raw 0 data 0 offsets-start)
    {:data data :offsets offsets}))

;; --- Block Iteration ---

(defn block-entries
  "Iterate over entries in a decoded block. Returns a seq of RowEntry maps.
   The returned entries have full keys restored."
  [{:keys [^bytes data offsets]}]
  (let [first-entry (when (seq offsets)
                      (let [buf (ByteBuffer/wrap data)]
                        (.order buf ByteOrder/BIG_ENDIAN)
                        (.position buf (int (first offsets)))
                        (codec/decode-row buf)))
        first-key (when first-entry
                    (codec/restore-full-key (byte-array 0)
                                           0
                                           (:key-suffix first-entry)))]
    (when first-key
      (mapv
       (fn [off]
         (let [buf (ByteBuffer/wrap data)]
           (.order buf ByteOrder/BIG_ENDIAN)
           (.position buf (int off))
           (let [decoded (codec/decode-row buf)
                 full-key (codec/restore-full-key first-key
                                                  (:key-prefix-len decoded)
                                                  (:key-suffix decoded))]
             (t/row-entry full-key
                          (:value decoded)
                          (:seq decoded)
                          (:create-ts decoded)
                          (:expire-ts decoded)))))
       offsets))))

(defn block-entries-reverse
  "Iterate over entries in a decoded block in reverse order.
   Returns a seq of RowEntry maps with full keys restored."
  [{:keys [^bytes data offsets]}]
  (let [first-entry (when (seq offsets)
                      (let [buf (ByteBuffer/wrap data)]
                        (.order buf ByteOrder/BIG_ENDIAN)
                        (.position buf (int (first offsets)))
                        (codec/decode-row buf)))
        first-key (when first-entry
                    (codec/restore-full-key (byte-array 0)
                                           0
                                           (:key-suffix first-entry)))]
    (when first-key
      (mapv
       (fn [off]
         (let [buf (ByteBuffer/wrap data)]
           (.order buf ByteOrder/BIG_ENDIAN)
           (.position buf (int off))
           (let [decoded (codec/decode-row buf)
                 full-key (codec/restore-full-key first-key
                                                  (:key-prefix-len decoded)
                                                  (:key-suffix decoded))]
             (t/row-entry full-key
                          (:value decoded)
                          (:seq decoded)
                          (:create-ts decoded)
                          (:expire-ts decoded)))))
       (rseq offsets)))))
