require "./spec_helper"
require "json"

describe AMQ::Protocol::Table do
  it "can be encoded and decoded" do
    data = {
      "bool"    => true,
      "int8"    => Int8::MAX,
      "uint8"   => UInt8::MAX,
      "int16"   => Int16::MAX,
      "uint16"  => UInt16::MAX,
      "int32"   => Int32::MAX,
      "uint32"  => UInt32::MAX,
      "int64"   => Int64::MAX,
      "float32" => 0.0_f32,
      # "float64" => 0.0_f64,
      "string" => "a" * 257,
      "array"  => [
        true,
        Int8::MAX,
        UInt8::MAX,
        Int16::MAX,
        UInt16::MAX,
        Int32::MAX,
        UInt32::MAX,
        Int64::MAX,
        0.0_f32,
        # 0.0_f64,
        "a" * 257,
        "aaaa".to_slice,
        Time.unix(Time.utc.to_unix),
        {"key" => "value"},
        nil,
      ],
      "byte_array" => "aaaa".to_slice,
      "time"       => Time.unix(Time.utc.to_unix),
      "hash"       => {"key" => 1},
      "nil"        => nil,
    }
    tbl = AMQ::Protocol::Table.new(data)
    io = IO::Memory.new
    io.write_bytes tbl, IO::ByteFormat::NetworkEndian
    io.pos.should eq(tbl.bytesize)
    io.pos = 0
    data2 = AMQ::Protocol::Table.from_io(io, IO::ByteFormat::NetworkEndian)
    data2.should eq tbl
    data2.to_h.should eq data
  end

  it "can be modified" do
    tbl = AMQ::Protocol::Table.new({"key" => "value"})
    tbl.bytesize.should eq(sizeof(UInt32) + 1 + "key".bytesize + 1 + sizeof(UInt32) + "value".bytesize)
    tbl["key"] = 1
    tbl.bytesize.should eq(sizeof(UInt32) + 1 + "key".bytesize + 1 + sizeof(Int32))
    io = IO::Memory.new
    io.write_bytes tbl, IO::ByteFormat::NetworkEndian
    io.rewind
    tbl2 = AMQ::Protocol::Table.from_io(io, IO::ByteFormat::NetworkEndian)
    tbl2.should eq tbl
    tbl2.bytesize.should eq(sizeof(UInt32) + 1 + "key".bytesize + 1 + sizeof(Int32))
  end

  it "comparision is semantic not per byte" do
    t1 = AMQ::Protocol::Table.new(Hash(String, AMQ::Protocol::Field){
      "a" => 1_u8,
      "b" => 1_u8,
    })
    t2 = AMQ::Protocol::Table.new(Hash(String, AMQ::Protocol::Field){
      "b" => 1_i32,
      "a" => 1_i64,
    })
    t1.should eq t2
  end

  it "can be created from namedtuple" do
    t1 = AMQ::Protocol::Table.new({b: 1_i32, a: 1_i64})
    t2 = AMQ::Protocol::Table.new(Hash(String, AMQ::Protocol::Field){
      "b" => 1_i32,
      "a" => 1_i64,
    })
    t1.should eq t2
  end

  it "can be encoded and decoded JSON::Any" do
    data = JSON.parse("{ \"a\": 1, \"b\": \"string\", \"c\": 0.2, \"d\": [1,2], \"e\": null }").as_h
    tbl = AMQ::Protocol::Table.new(data)
    tbl.to_h.should eq({"a" => 1, "b" => "string", "c" => 0.2, "d" => [1, 2], "e" => nil})
    io = IO::Memory.new
    io.write_bytes tbl, IO::ByteFormat::NetworkEndian
    io.pos.should eq(tbl.bytesize)
    io.pos = 0
    data2 = AMQ::Protocol::Table.from_io(io, IO::ByteFormat::NetworkEndian)
    data2.should eq tbl
  end

  it "can be cloned" do
    t1 = AMQ::Protocol::Table.new({b: 1_i32, a: 1_i64})
    t2 = t1.clone
    t2.should eq t1
    t2["c"] = 2
    t2.should_not eq t1
  end

  describe "#to_json" do
    it "can be json serialized" do
      data = {
        a: 1,
        b: "string",
        c: 0.2,
        d: [1, 2],
        e: nil,
        f: "foo".to_slice,
      }
      expected = data.merge({
        f: Base64.encode("foo".to_slice),
      })
      t1 = AMQ::Protocol::Table.new(data)
      json = t1.to_json
      json.should eq expected.to_json
    end
  end

  describe "#to_s" do
    it "prints the fields like a Hash, nested tables included" do
      inner = AMQ::Protocol::Table.new({"count" => 1_i64, "reason" => "expired"})
      tbl = AMQ::Protocol::Table.new({"x-max-length" => 10, "x-death" => [inner] of AMQ::Protocol::Field, "nested" => inner})
      tbl.to_s.should eq %({"x-max-length" => 10, "x-death" => [{"count" => 1, "reason" => "expired"}], "nested" => {"count" => 1, "reason" => "expired"}})
    end
  end

  it "can be empty" do
    t1 = AMQ::Protocol::Table.new(nil)
    t1.should be_empty
  end

  it "supports #delete" do
    t1 = AMQ::Protocol::Table.new({a: 1, b: "foo"})
    t1.delete("a").should eq 1
    t1["a"]?.should be_nil
    t1.to_h.should eq({"b" => "foo"})
  end

  it "supports #reject!" do
    t1 = AMQ::Protocol::Table.new({a: 1, b: "foo"})
    t1.reject! { |k, _v| k.in?("a") }
    t1.to_h.should eq({"b" => "foo"})
  end

  describe "#merge!" do
    it "supports Table" do
      t1 = AMQ::Protocol::Table.new({a: 1, b: "foo"})
      t2 = AMQ::Protocol::Table.new({c: nil})
      t1.merge!(t2)
      t1.to_h.should eq({"a" => 1, "b" => "foo", "c" => nil})
    end

    it "supports NamedTuple" do
      t1 = AMQ::Protocol::Table.new({a: 1, b: "foo"})
      t1.merge!({c: nil, b: "bar"})
      t1["a"].should eq 1
      t1["b"].should eq "bar"
      t1["c"].should be_nil
      t1.size.should eq 3
      t1.to_h.should eq({"a" => 1, "b" => "bar", "c" => nil})
    end

    it "supports Hash(String, Field)" do
      t1 = AMQ::Protocol::Table.new({a: 1, b: "foo"})
      t1.merge!({"c" => nil} of String => AMQ::Protocol::Field)
      t1.to_h.should eq({"a" => 1, "b" => "foo", "c" => nil})
    end

    it "supports merging itself" do
      t1 = AMQ::Protocol::Table.new({a: 1, b: "foo", c: nil})
      t1.merge!(t1)
      t1.to_h.should eq({"a" => 1, "b" => "foo", "c" => nil})
      t1.size.should eq 3
    end
  end

  it "raises when table bytes end before the declared table size" do
    bytes = Bytes[0_u8, 0_u8, 0_u8, 10_u8]
    expect_raises(IO::EOFError) do
      AMQ::Protocol::Table.from_bytes(bytes, IO::ByteFormat::NetworkEndian)
    end
  end

  it "raises when IO ends before the declared table size" do
    io = IO::Memory.new(Bytes[0_u8, 0_u8, 0_u8, 10_u8])
    expect_raises(IO::EOFError) do
      AMQ::Protocol::Table.from_io(io, IO::ByteFormat::NetworkEndian)
    end
  end

  it "raises when a byte-array field ends before its declared size" do
    bytes = Bytes[
      0_u8, 0_u8, 0_u8, 7_u8, # table size
      1_u8, 120_u8,           # key: "x"
      120_u8,                 # field type: byte array
      0_u8, 0_u8, 0_u8, 10_u8 # byte-array size
    ]
    table = AMQ::Protocol::Table.from_bytes(bytes, IO::ByteFormat::NetworkEndian)
    expect_raises(IO::EOFError) { table["x"] }
  end

  it "can add fields" do
    t1 = AMQ::Protocol::Table.new({"foo": "bar"})
    t1["x-stream-offset"] = 1i64
    t1["x-delay"]?.should be_nil
    t1.to_h.should eq({"foo" => "bar", "x-stream-offset" => 1i64})
  end

  it "can add to fields to empty" do
    t1 = AMQ::Protocol::Table.new
    t1["x-stream-offset"] = 1i64
    t1["x-delay"]?.should be_nil
    t1.to_h.should eq({"x-stream-offset" => 1i64})
  end

  it "hash values for two semantically tables are the same" do
    t1 = AMQ::Protocol::Table.new({a: 1, b: "foo"})
    t2 = AMQ::Protocol::Table.new({b: "foo", a: 1})
    t1.hash.should eq t2.hash
  end

  describe "#==" do
    it "should return true if both are empty" do
      t1 = AMQ::Protocol::Table.new
      t2 = AMQ::Protocol::Table.new
      (t1 == t2).should be_true
    end

    it "should return true if both have same elements in same order" do
      t1 = AMQ::Protocol::Table.new({a: 1, b: "two", c: 3.0})
      t2 = AMQ::Protocol::Table.new({a: 1, b: "two", c: 3.0})
      (t1 == t2).should be_true
      (t2 == t1).should be_true
    end

    it "should return true if both have same elements in different order" do
      t1 = AMQ::Protocol::Table.new({a: 1, b: "two", c: 3.0})
      t2 = AMQ::Protocol::Table.new({c: 3.0, b: "two", a: 1})
      (t1 == t2).should be_true
      (t2 == t1).should be_true
    end

    it "should return false if one is empty" do
      t1 = AMQ::Protocol::Table.new({a: 1, b: 2, c: 3})
      t2 = AMQ::Protocol::Table.new
      (t1 == t2).should be_false
      (t2 == t1).should be_false
    end

    it "should return false when both have same keys but different values" do
      t1 = AMQ::Protocol::Table.new({a: 1, b: 2, c: 3})
      t2 = AMQ::Protocol::Table.new({a: "one", b: "two", c: "three"})
      (t1 == t2).should be_false
      (t2 == t1).should be_false
    end

    it "should return false if self value is nil and missing in other" do
      t1 = AMQ::Protocol::Table.new({a: nil})
      t2 = AMQ::Protocol::Table.new({b: "hi"})
      (t1 == t2).should be_false
      (t2 == t1).should be_false
    end
  end

  describe "#each" do
    it "should not call block if empty" do
      t1 = AMQ::Protocol::Table.new
      called = false
      t1.each { called = true }
      called.should be_false
    end

    it "should iterate keys in the order they are added" do
      t1 = AMQ::Protocol::Table.new({c: 1, b: 2, a: 3})
      i = 0
      expected = {"c", "b", "a"}
      t1.each do |key, value|
        key.should eq expected[i]
        value.should eq(i += 1)
      end
    end

    it "can be nested" do
      t1 = AMQ::Protocol::Table.new({a: 1, b: 2, c: 3})
      i = 0
      t1.each do
        t1.each do
          i += 1
        end
      end
      i.should eq 9
    end
  end

  describe "#any?(&)" do
    it "should return false when empty" do
      t1 = AMQ::Protocol::Table.new
      t1.any? { }.should be_false
    end

    it "should return false when block return false for all invocations" do
      t1 = AMQ::Protocol::Table.new({"a": 1, "b": 2, "c": 3})
      t1.any? { |_, value| value == 4 }.should be_false
    end

    it "should return true and stop iteration if block returns true" do
      t1 = AMQ::Protocol::Table.new({"a": 1, "b": 2, "c": 3, "d": 4})
      i = 0
      t1.any? do |_, value|
        i += 1
        value == 3
      end.should be_true
      i.should eq 3
    end
  end

  describe "#all?(&)" do
    it "should return true when empty" do
      t1 = AMQ::Protocol::Table.new
      t1.all? { }.should be_true
    end

    it "should return true when block return true for all invocations" do
      t1 = AMQ::Protocol::Table.new({"a": 1, "b": 2, "c": 3})
      t1.all? { |_, value| value.as(Int32) < 100 }.should be_true
    end

    it "should return false and stop iteration if block returns true" do
      t1 = AMQ::Protocol::Table.new({"a": 1, "b": 2, "c": 3, "d": 4})
      i = 0
      t1.all? do |_, value|
        i += 1
        value.as(Int32) < 3
      end.should be_false
      i.should eq 3
    end
  end

  it "can be iterated concurrently from fibers across threads" do
    hash = Hash(String, AMQ::Protocol::Field).new
    50.times { |i| hash["key#{i}"] = "value#{i}" }
    t1 = AMQ::Protocol::Table.new(hash)
    t2 = AMQ::Protocol::Table.new(hash)

    consumers = Fiber::ExecutionContext::Parallel.new("consumers", 8)
    fiber_count = 16
    iterations = 200
    done = Channel(Exception?).new(fiber_count)

    fiber_count.times do
      consumers.spawn do
        err : Exception? = nil
        begin
          iterations.times do
            (t1 == t2).should be_true
          end
        rescue ex
          err = ex
        end
        done.send(err)
      end
    end

    fiber_count.times do
      if ex = done.receive
        raise ex
      end
    end
  end

  # Verifies bugfix for Sub-table memory corruption
  # https://github.com/cloudamqp/amq-protocol.cr/pull/14
  describe "should not overwrite sub-tables memory when reassigning values in a Table" do
    it "when reassigning a Table" do
      parent_table = AMQ::Protocol::Table.new
      child_table = AMQ::Protocol::Table.new({"a": "b"})
      parent_table["table"] = child_table

      # Read child_table from io
      table_from_io = parent_table["table"].as(AMQ::Protocol::Table)

      # Overwrite child_table data in parent_table
      parent_table["table"] = "foo"

      # Verify that read_table wasn't modified by reassignment of "table"
      table_from_io.should eq child_table
    end

    it "when reassigning a string" do
      parent_table = AMQ::Protocol::Table.new
      child_table = AMQ::Protocol::Table.new({"abc": "123"})

      parent_table["foo"] = "bar"
      parent_table["tbl"] = child_table

      # Read child_table from io
      read_table = parent_table["tbl"].as(AMQ::Protocol::Table)

      # Overwrite string "foo" in parent_table
      parent_table["foo"] = "foooo"

      # Verify that read_table wasn't modified by reassignment of "foo"
      read_table.should eq child_table
    end
  end

  it "can add fields" do
    t1 = AMQ::Protocol::Table.new({"foo": "bar"})
    t1["x-stream-offset"] = 1i64
    t1["x-delay"]?.should be_nil
    t1.to_h.should eq({"foo" => "bar", "x-stream-offset" => 1i64})
  end

  it "can add to fields to empty" do
    t1 = AMQ::Protocol::Table.new
    t1["x-stream-offset"] = 1i64
    t1["x-delay"]?.should be_nil
    t1.to_h.should eq({"x-stream-offset" => 1i64})
  end

  describe "#has_entry?" do
    it "returns true when key is present and value is equal" do
      t1 = AMQ::Protocol::Table.new({str: "foo", int: 42, bool: true, nilval: nil, float: 1.5})
      t1.has_entry?("str", "foo").should be_true
      t1.has_entry?("int", 42).should be_true
      t1.has_entry?("bool", true).should be_true
      t1.has_entry?("nilval", nil).should be_true
      t1.has_entry?("float", 1.5).should be_true
    end

    it "returns false when key is present but value differs" do
      t1 = AMQ::Protocol::Table.new({str: "foo", int: 42, bool: true})
      t1.has_entry?("str", "bar").should be_false
      t1.has_entry?("str", "fo").should be_false
      t1.has_entry?("int", 43).should be_false
      t1.has_entry?("bool", false).should be_false
    end

    it "returns false when key is absent" do
      t1 = AMQ::Protocol::Table.new({a: 1})
      t1.has_entry?("b", 1).should be_false
      AMQ::Protocol::Table.new.has_entry?("a", 1).should be_false
    end

    it "compares numerics across types" do
      t1 = AMQ::Protocol::Table.new({a: 1_i64, b: 1_u8})
      t1.has_entry?("a", 1_i32).should be_true
      t1.has_entry?("b", 1_i64).should be_true
      t1.has_entry?("a", 2_i32).should be_false
    end

    it "returns false on type mismatch" do
      t1 = AMQ::Protocol::Table.new({str: "1", bytes: "foo".to_slice, int: 1})
      t1.has_entry?("str", 1).should be_false
      t1.has_entry?("bytes", "foo").should be_false
      t1.has_entry?("int", "1").should be_false
    end

    it "compares nested table values" do
      t1 = AMQ::Protocol::Table.new({nested: {"a" => 1}})
      t1.has_entry?("nested", AMQ::Protocol::Table.new({a: 1})).should be_true
      t1.has_entry?("nested", AMQ::Protocol::Table.new({a: 2})).should be_false
    end

    it "compares against the first occurrence when keys are duplicated" do
      first = AMQ::Protocol::Table.new({a: "first"})
      second = AMQ::Protocol::Table.new({a: "second", b: 1})
      bytes = Bytes.new(first.to_slice.size + second.to_slice.size)
      first.to_slice.copy_to(bytes)
      second.to_slice.copy_to(bytes + first.to_slice.size)
      degenerate = AMQ::Protocol::Table.new(bytes)
      degenerate["a"].should eq "first" # fetch semantics
      degenerate.has_entry?("a", "first").should be_true
      degenerate.has_entry?("a", "second").should be_false
      degenerate.has_entry?("b", 1).should be_true
    end

    it "behaves like has_key? && fetch == value" do
      t1 = AMQ::Protocol::Table.new({str: "foo", int: 42, nilval: nil})
      {"str", "int", "nilval", "missing"}.each do |key|
        {"foo", 42, nil, "other"}.each do |value|
          expected = t1.has_key?(key) && t1[key] == value
          t1.has_entry?(key, value).should eq(expected)
        end
      end
    end
  end

  it "overwrites a same-type fixed-size value in place without resizing" do
    t1 = AMQ::Protocol::Table.new({"a": 1i64, "b": "tail"})
    bytesize_before = t1.bytesize
    t1["a"] = 42i64
    t1.bytesize.should eq bytesize_before
    t1.to_h.should eq({"a" => 42i64, "b" => "tail"})
  end

  it "replaces a value when the new type differs from the existing one" do
    t1 = AMQ::Protocol::Table.new({"a": 1i32, "b": "tail"})
    t1["a"] = 42i64
    t1.to_h.should eq({"a" => 42i64, "b" => "tail"})
  end

  describe "#freeze" do
    it "returns self" do
      tbl = AMQ::Protocol::Table.new({"key" => "value"})
      tbl.freeze.should be tbl
    end

    it "raises on []=" do
      tbl = AMQ::Protocol::Table.new({"key" => "value"}).freeze
      expect_raises(AMQ::Protocol::Table::FrozenError, "Can't modify frozen Table") do
        tbl["other"] = 1
      end
    end

    it "raises on delete" do
      tbl = AMQ::Protocol::Table.new({"key" => "value"}).freeze
      expect_raises(AMQ::Protocol::Table::FrozenError) { tbl.delete("key") }
    end

    it "raises on reject!" do
      tbl = AMQ::Protocol::Table.new({"key" => "value"}).freeze
      expect_raises(AMQ::Protocol::Table::FrozenError) { tbl.reject! { true } }
    end

    it "raises on merge!" do
      tbl = AMQ::Protocol::Table.new({"key" => "value"}).freeze
      expect_raises(AMQ::Protocol::Table::FrozenError) { tbl.merge!({"other" => 1}) }
    end

    it "leaves the table unmodified when a mutation is rejected" do
      tbl = AMQ::Protocol::Table.new({"key" => "value", "int" => 1}).freeze
      before = tbl.to_slice.clone
      expect_raises(AMQ::Protocol::Table::FrozenError) { tbl["int"] = 2 }
      expect_raises(AMQ::Protocol::Table::FrozenError) { tbl.delete("key") }
      tbl.to_slice.should eq before
      tbl.to_h.should eq({"key" => "value", "int" => 1})
    end

    it "can still be read and encoded" do
      tbl = AMQ::Protocol::Table.new({"key" => "value", "int" => 1}).freeze
      tbl["key"].should eq "value"
      tbl["missing"]?.should be_nil
      tbl.has_key?("int").should be_true
      tbl.has_entry?("key", "value").should be_true
      tbl.size.should eq 2
      io = IO::Memory.new
      io.write_bytes tbl, IO::ByteFormat::NetworkEndian
      io.rewind
      AMQ::Protocol::Table.from_io(io, IO::ByteFormat::NetworkEndian).should eq tbl
    end

    it "raises instead of copy-on-writing a read-only buffer" do
      io = IO::Memory.new
      io.write_bytes AMQ::Protocol::Table.new({"key" => "value"}), IO::ByteFormat::NetworkEndian
      read_only_io = IO::Memory.new(io.to_slice, false)
      tbl = AMQ::Protocol::Table.from_io(read_only_io, IO::ByteFormat::NetworkEndian).freeze
      expect_raises(AMQ::Protocol::Table::FrozenError) { tbl["other"] = 1 }
      tbl.to_h.should eq({"key" => "value"})
    end

    it "does not propagate to clones" do
      tbl = AMQ::Protocol::Table.new({"key" => "value"}).freeze
      clone = tbl.clone
      clone["other"] = 1
      clone.to_h.should eq({"key" => "value", "other" => 1})
      tbl.to_h.should eq({"key" => "value"})
    end
  end
end
