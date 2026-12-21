require "./spec_helper"

private alias Cache = AMQ::Protocol::ShortString::Cache

private def encode(str : String) : Bytes
  io = IO::Memory.new
  io.write_bytes AMQ::Protocol::ShortString.new(str)
  io.to_slice
end

private def frames(cache, *frames) : AMQ::Protocol::Stream
  io = IO::Memory.new
  frames.each &.to_io(io, IO::ByteFormat::NetworkEndian)
  io.rewind
  AMQ::Protocol::Stream.new(io, short_string_cache: cache)
end

private def publish(exchange, routing_key)
  AMQ::Protocol::Frame::Basic::Publish.new(1_u16, 0_u16, exchange, routing_key, false, false)
end

# Strings that all map to the same set as *base*
private def same_set(base : String, count : Int32) : Array(String)
  set = Cache.set(base.to_slice)
  (0..).each.map { |i| "#{base}-#{i}" }.select { |str| Cache.set(str.to_slice) == set }.first(count).to_a
end

describe AMQ::Protocol::ShortString::Cache do
  it "returns the same string for the same bytes" do
    cache = Cache.new
    a = cache.fetch("amq.direct".to_slice)
    a.should eq "amq.direct"
    cache.fetch("amq.direct".to_slice).should be a
  end

  it "decodes every length correctly" do
    cache = Cache.new
    (1..255).each do |len|
      str = String.build { |io| len.times { |i| io << ('a' + (i * 7 + len) % 26) } }
      cache.fetch(str.to_slice).should eq str
      cache.fetch(str.to_slice).should be cache.fetch(str.to_slice)
    end
  end

  it "keeps names that differ only in the middle apart" do
    cache = Cache.new
    keys = (100..107).map { |i| "orders.eu.#{i}.created" }
    first = keys.map { |k| cache.fetch(k.to_slice) }
    keys.map { |k| cache.fetch(k.to_slice) }.should eq keys
    keys.each_with_index.count { |k, i| cache.fetch(k.to_slice).same?(first[i]) }.should be >= 6
  end

  it "keeps two strings of a set, evicting the oldest for a third" do
    cache = Cache.new
    a, b, c = same_set("rk", 3)
    sa = cache.fetch(a.to_slice)
    sb = cache.fetch(b.to_slice)
    cache.fetch(a.to_slice).should be sa
    cache.fetch(b.to_slice).should be sb
    sc = cache.fetch(c.to_slice)
    sc.should eq c
    cache.fetch(b.to_slice).should be sb # newer of the two kept
    cache.fetch(c.to_slice).should be sc
    cache.fetch(a.to_slice).should_not be sa
    cache.fetch(a.to_slice).should eq a
  end

  it "returns the empty string" do
    Cache.new.fetch(Bytes.empty).should eq ""
  end

  it "doesn't keep a reference to the bytes it decoded" do
    cache = Cache.new
    bytes = "mutable".to_slice.dup
    s = cache.fetch(bytes)
    bytes[0] = 'M'.ord.to_u8
    s.should eq "mutable"
    cache.fetch(bytes).should eq "Mutable"
  end

  it "returns the right strings when shared between threads" do
    cache = Cache.new
    # more strings than a set holds, so the threads keep replacing each other's
    strings = same_set("shared", 6)
    errors = Atomic(Int32).new(0)
    threads = Array.new(4) do |offset|
      Thread.new do
        50_000.times do |i|
          str = strings[(i + offset) % strings.size]
          errors.add(1) unless cache.fetch(str.to_slice) == str
        end
      end
    end
    threads.each &.join
    errors.get.should eq 0
  end
end

describe AMQ::Protocol::ShortString do
  it "reuses the exchange and routing key across frames from a stream" do
    stream = frames(Cache.new, publish("exchange", "routing.key"), publish("exchange", "routing.key"))
    f1 = stream.next_frame.as(AMQ::Protocol::Frame::Basic::Publish)
    f2 = stream.next_frame.as(AMQ::Protocol::Frame::Basic::Publish)
    {f1.exchange, f1.routing_key}.should eq({"exchange", "routing.key"})
    f2.exchange.should be f1.exchange
    f2.routing_key.should be f1.routing_key
  end

  it "shares a cache between streams" do
    cache = Cache.new
    a = frames(cache, publish("exchange", "rk")).next_frame.as(AMQ::Protocol::Frame::Basic::Publish)
    b = frames(cache, publish("exchange", "rk")).next_frame.as(AMQ::Protocol::Frame::Basic::Publish)
    b.exchange.should be a.exchange
  end

  it "uses the global cache by default" do
    AMQ::Protocol::Stream.new(IO::Memory.new).short_string_cache.should be Cache.global
  end

  it "allocates each string from a stream without a cache" do
    stream = frames(nil, publish("exchange", "rk"), publish("exchange", "rk"))
    f1 = stream.next_frame.as(AMQ::Protocol::Frame::Basic::Publish)
    f2 = stream.next_frame.as(AMQ::Protocol::Frame::Basic::Publish)
    f2.exchange.should eq f1.exchange
    f2.exchange.should_not be f1.exchange
  end

  it "caches the property strings from a stream, except the message and correlation ids" do
    props = AMQ::Protocol::Properties.new(content_type: "application/json", content_encoding: "gzip",
      message_id: "id", correlation_id: "corr", reply_to: "replies", expiration: "60000",
      type: "order.created", user_id: "guest", app_id: "shop")
    header = AMQ::Protocol::Frame::Header.new(1_u16, 60_u16, 0_u16, 0_u64, props)
    stream = frames(Cache.new, header, header)
    h1 = stream.next_frame.as(AMQ::Protocol::Frame::Header)
    h2 = stream.next_frame.as(AMQ::Protocol::Frame::Header)
    h1.properties.should eq props
    p1, p2 = h1.properties, h2.properties
    p2.content_type.should be p1.content_type
    p2.content_encoding.should be p1.content_encoding
    p2.reply_to.should be p1.reply_to
    p2.expiration.should be p1.expiration
    p2.type.should be p1.type
    p2.user_id.should be p1.user_id
    p2.app_id.should be p1.app_id
    h2.properties.message_id.should_not be h1.properties.message_id
    h2.properties.correlation_id.should_not be h1.properties.correlation_id
  end

  it "raises on a short string cut off in a stream" do
    io = IO::Memory.new
    # a method frame whose exchange name claims 10 bytes, only 3 present
    io.write_byte 1_u8
    io.write_bytes 1_u16, IO::ByteFormat::NetworkEndian
    io.write_bytes 100_u32, IO::ByteFormat::NetworkEndian
    io.write_bytes 60_u16, IO::ByteFormat::NetworkEndian
    io.write_bytes 40_u16, IO::ByteFormat::NetworkEndian
    io.write_bytes 0_u16, IO::ByteFormat::NetworkEndian
    io.write_byte 10_u8
    io.write "abc".to_slice
    io.rewind
    expect_raises(IO::EOFError) { AMQ::Protocol::Stream.new(io, short_string_cache: Cache.new).next_frame }
  end

  it "raises on a short string longer than what is left of its frame" do
    io = IO::Memory.new
    # a 10 byte method frame whose exchange name claims 10 bytes, 3 left in the frame
    io.write_byte 1_u8
    io.write_bytes 1_u16, IO::ByteFormat::NetworkEndian
    io.write_bytes 10_u32, IO::ByteFormat::NetworkEndian
    io.write_bytes 60_u16, IO::ByteFormat::NetworkEndian
    io.write_bytes 40_u16, IO::ByteFormat::NetworkEndian
    io.write_bytes 0_u16, IO::ByteFormat::NetworkEndian
    io.write_byte 10_u8
    io.write "abcdefghij".to_slice
    io.write_byte 206_u8
    io.rewind
    expect_raises(AMQ::Protocol::Error::FrameSizeError) do
      AMQ::Protocol::Stream.new(io, short_string_cache: Cache.new).next_frame
    end
  end

  it "allocates a new string from another IO unless given a cache" do
    bytes = encode("plain")
    a = AMQ::Protocol::ShortString.from_io(IO::Memory.new(bytes))
    a.should eq "plain"
    AMQ::Protocol::ShortString.from_io(IO::Memory.new(bytes)).should_not be a
    cache = Cache.new
    b = AMQ::Protocol::ShortString.from_io(IO::Memory.new(bytes), cache: cache)
    AMQ::Protocol::ShortString.from_io(IO::Memory.new(bytes), cache: cache).should be b
  end

  it "decodes from bytes through the global cache, a given one or none" do
    bytes = encode("prefix") + encode("key")
    AMQ::Protocol::ShortString.from_bytes(bytes + 7).should be AMQ::Protocol::ShortString.from_bytes(bytes + 7)
    cache = Cache.new
    a = AMQ::Protocol::ShortString.from_bytes(bytes + 7, cache: cache)
    a.should eq "key"
    AMQ::Protocol::ShortString.from_bytes(bytes + 7, cache: cache).should be a
    b = AMQ::Protocol::ShortString.from_bytes(bytes + 7, cache: nil)
    b.should eq "key"
    b.should_not be a
    AMQ::Protocol::ShortString.from_bytes(encode(""), cache: cache).should eq ""
  end

  it "decodes properties from bytes through the global cache, except the ids" do
    props = AMQ::Protocol::Properties.new(content_type: "text/x-props-spec", reply_to: "props-spec-replies", message_id: "1", correlation_id: "2")
    io = IO::Memory.new
    io.write_bytes props, IO::ByteFormat::SystemEndian
    bytes = io.to_slice
    p1 = AMQ::Protocol::Properties.from_bytes(bytes, IO::ByteFormat::SystemEndian)
    p2 = AMQ::Protocol::Properties.from_bytes(bytes, IO::ByteFormat::SystemEndian)
    p1.should eq props
    p2.content_type.should be p1.content_type
    p2.reply_to.should be p1.reply_to
    p2.message_id.should_not be p1.message_id
    p2.correlation_id.should_not be p1.correlation_id
  end
end
