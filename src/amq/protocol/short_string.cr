module AMQ
  module Protocol
    struct ShortString
      def initialize(@str : String)
      end

      def to_io(io, format = nil) : Nil
        raise ArgumentError.new("Short string too long, max #{UInt8::MAX}") if @str.bytesize > UInt8::MAX
        io.write_byte(@str.bytesize.to_u8)
        io.write(@str.to_slice)
      end

      # Decodes through *cache* unless it's nil, see `Cache`. Defaults to the
      # cache of a `Stream`, nil for other IOs.
      def self.from_io(io, format = nil, *, cache : Cache? = default_cache(io)) : String
        sz = io.read_byte || raise IO::EOFError.new("Can't read short string")
        return io.read_string(sz) unless cache
        buf = uninitialized UInt8[255]
        slice = buf.to_slice[0, sz]
        io.read_fully(slice)
        cache.fetch(slice)
      end

      # Decodes through *cache* unless it's nil, see `Cache`. Defaults to
      # `Cache.global`.
      def self.from_bytes(bytes, format = nil, *, cache : Cache? = Cache.global) : String
        sz = bytes[0]
        if cache
          cache.fetch(Bytes.new((bytes + 1).to_unsafe, sz, read_only: true))
        else
          String.new((bytes + 1).to_unsafe, sz)
        end
      end

      private def self.default_cache(io : Stream) : Cache?
        io.short_string_cache
      end

      private def self.default_cache(io) : Cache?
        nil
      end

      def self.skip(io) : Nil
        sz = io.read_byte || raise IO::EOFError.new("Can't read short string")
        io.skip(sz)
      end
    end
  end
end
