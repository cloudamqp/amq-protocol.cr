module AMQ
  module Protocol
    struct ShortString
      # Returns the same `String` for bytes decoded recently, instead of
      # allocating a new one. Safe to share between threads.
      #
      # 2-way set associative, FIFO: a hit doesn't move a string. A hash tag
      # per slot finds misses without reading the cached strings.
      class Cache
        SLOTS = 128
        SETS  = SLOTS // 2

        # The default cache of `ShortString.from_bytes` and `Stream`
        class_getter global = new

        @slots = StaticArray(Atomic(String?), SLOTS).new { Atomic(String?).new(nil) }
        @tags = StaticArray(Atomic(UInt64), SLOTS).new { Atomic(UInt64).new(0_u64) }

        # Returns the cached string with the bytes of *slice*, or a new one
        def fetch(slice : Bytes) : String
          sz = slice.size
          return "" if sz == 0
          ptr = slice.to_unsafe
          h = Cache.hash(ptr, sz)
          i = Cache.set(h) * 2
          # Calls on `#value` act on the slot in place, not on a copy
          slots = pointerof(@slots).as(Atomic(String?)*) + i
          tags = pointerof(@tags).as(Atomic(UInt64)*) + i
          # A tag and its string are written separately, so a hit is only
          # trusted after comparing the bytes. Acquire pairs with the release
          # on insert, so a string's bytes are visible before the string is.
          tag_a = tags.value.get(:acquire)
          if tag_a == h && (a = slots.value.get(:acquire)) && Cache.equal?(a, ptr, sz)
            return a
          end
          if (tags + 1).value.get(:acquire) == h && (b = (slots + 1).value.get(:acquire)) && Cache.equal?(b, ptr, sz)
            return b
          end
          s = String.new(ptr, sz)
          if a = slots.value.get(:acquire)
            (slots + 1).value.set(a, :release)
            (tags + 1).value.set(tag_a, :release)
          end
          slots.value.set(s, :release)
          tags.value.set(h, :release)
          s
        end

        protected def self.equal?(s : String, ptr : UInt8*, sz : Int32) : Bool
          s.bytesize == sz && s.to_unsafe.memcmp(ptr, sz) == 0
        end

        # :nodoc:
        def self.set(slice : Bytes) : Int32
          set(hash(slice.to_unsafe, slice.size))
        end

        protected def self.set(hash : UInt64) : Int32
          # The top 32 bits scaled to 0...SETS, in range for any SETS
          (((hash >> 32) &* SETS) >> 32).to_i32
        end

        # Mixes all bytes into the tag, not just a prefix
        protected def self.hash(ptr : UInt8*, sz : Int32) : UInt64
          h = sz.to_u64 &* 0x9E3779B97F4A7C15_u64
          i = 0
          while i + 8 <= sz
            h = (h ^ load64(ptr + i, 8)) &* 0xBF58476D1CE4E5B9_u64
            i += 8
          end
          h = (h ^ load64(ptr + i, sz - i)) &* 0x94D049BB133111EB_u64 if i < sz
          h
        end

        # Up to 8 bytes as a UInt64, without an unaligned typed load
        private def self.load64(ptr : UInt8*, n : Int32) : UInt64
          v = 0_u64
          pointerof(v).as(UInt8*).copy_from(ptr, n)
          v
        end
      end
    end
  end
end
