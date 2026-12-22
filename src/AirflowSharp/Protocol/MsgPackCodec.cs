using System.Buffers.Binary;
using System.Text;

namespace AirflowSharp.Protocol;

/// <summary>
/// Zero-reflection, NativeAOT-safe MessagePack encoder and decoder supporting the full subset of
/// MessagePack types used by Apache Airflow's Task Execution Interface (msgspec wire format),
/// including MessagePack ext type -1 timestamps.
/// </summary>
public static class MsgPackCodec
{
    public static byte[] Encode(object? value)
    {
        using var ms = new MemoryStream(256);
        WriteValue(ms, value);
        return ms.ToArray();
    }

    public static object? Decode(ReadOnlySpan<byte> data)
    {
        int offset = 0;
        return ReadValue(data, ref offset);
    }

    private static void WriteValue(Stream s, object? value)
    {
        switch (value)
        {
            case null:
                s.WriteByte(0xc0);
                return;
            case bool b:
                s.WriteByte(b ? (byte)0xc3 : (byte)0xc2);
                return;
            case sbyte sb:
                WriteInt64(s, sb);
                return;
            case byte by:
                WriteUInt64(s, by);
                return;
            case short sh:
                WriteInt64(s, sh);
                return;
            case ushort ush:
                WriteUInt64(s, ush);
                return;
            case int i:
                WriteInt64(s, i);
                return;
            case uint ui:
                WriteUInt64(s, ui);
                return;
            case long l:
                WriteInt64(s, l);
                return;
            case ulong ul:
                WriteUInt64(s, ul);
                return;
            case float f:
                WriteFloat64(s, f);
                return;
            case double d:
                WriteFloat64(s, d);
                return;
            case decimal dec:
                WriteFloat64(s, (double)dec);
                return;
            case string str:
                WriteString(s, str);
                return;
            case DateTime dt:
                WriteString(s, dt.ToUniversalTime().ToString("O"));
                return;
            case DateTimeOffset dto:
                WriteString(s, dto.ToUniversalTime().ToString("O"));
                return;
            case Guid guid:
                WriteString(s, guid.ToString());
                return;
            case byte[] bin:
                WriteBinary(s, bin);
                return;
            case IDictionary<string, object?> dict:
                WriteMapHeader(s, dict.Count);
                foreach (var kv in dict)
                {
                    WriteString(s, kv.Key);
                    WriteValue(s, kv.Value);
                }
                return;
            case IReadOnlyDictionary<string, object?> roDict:
                WriteMapHeader(s, roDict.Count);
                foreach (var kv in roDict)
                {
                    WriteString(s, kv.Key);
                    WriteValue(s, kv.Value);
                }
                return;
            case IList<object?> list:
                WriteArrayHeader(s, list.Count);
                for (int i = 0; i < list.Count; i++)
                {
                    WriteValue(s, list[i]);
                }
                return;
            case IReadOnlyList<object?> roList:
                WriteArrayHeader(s, roList.Count);
                for (int i = 0; i < roList.Count; i++)
                {
                    WriteValue(s, roList[i]);
                }
                return;
            case IEnumerable<object?> seq:
                var materialized = seq.ToList();
                WriteArrayHeader(s, materialized.Count);
                foreach (var item in materialized)
                {
                    WriteValue(s, item);
                }
                return;
            default:
                throw new NotSupportedException($"Unsupported MessagePack value type: {value.GetType().FullName}");
        }
    }

    private static void WriteInt64(Stream s, long v)
    {
        if (v >= 0) { WriteUInt64(s, (ulong)v); return; }
        if (v >= -32) { s.WriteByte((byte)v); return; }
        if (v >= sbyte.MinValue) { s.WriteByte(0xd0); s.WriteByte((byte)(sbyte)v); return; }
        if (v >= short.MinValue)
        {
            s.WriteByte(0xd1);
            Span<byte> buf = stackalloc byte[2];
            BinaryPrimitives.WriteInt16BigEndian(buf, (short)v);
            s.Write(buf);
            return;
        }
        if (v >= int.MinValue)
        {
            s.WriteByte(0xd2);
            Span<byte> buf = stackalloc byte[4];
            BinaryPrimitives.WriteInt32BigEndian(buf, (int)v);
            s.Write(buf);
            return;
        }
        s.WriteByte(0xd3);
        Span<byte> buf8 = stackalloc byte[8];
        BinaryPrimitives.WriteInt64BigEndian(buf8, v);
        s.Write(buf8);
    }

    private static void WriteUInt64(Stream s, ulong v)
    {
        if (v <= 0x7f) { s.WriteByte((byte)v); return; }
        if (v <= byte.MaxValue) { s.WriteByte(0xcc); s.WriteByte((byte)v); return; }
        if (v <= ushort.MaxValue)
        {
            s.WriteByte(0xcd);
            Span<byte> buf = stackalloc byte[2];
            BinaryPrimitives.WriteUInt16BigEndian(buf, (ushort)v);
            s.Write(buf);
            return;
        }
        if (v <= uint.MaxValue)
        {
            s.WriteByte(0xce);
            Span<byte> buf = stackalloc byte[4];
            BinaryPrimitives.WriteUInt32BigEndian(buf, (uint)v);
            s.Write(buf);
            return;
        }
        s.WriteByte(0xcf);
        Span<byte> buf8 = stackalloc byte[8];
        BinaryPrimitives.WriteUInt64BigEndian(buf8, v);
        s.Write(buf8);
    }

    private static void WriteFloat64(Stream s, double v)
    {
        s.WriteByte(0xcb);
        Span<byte> buf = stackalloc byte[8];
        BinaryPrimitives.WriteDoubleBigEndian(buf, v);
        s.Write(buf);
    }

    private static void WriteString(Stream s, string str)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(str);
        int len = bytes.Length;
        if (len <= 31) s.WriteByte((byte)(0xa0 | len));
        else if (len <= byte.MaxValue) { s.WriteByte(0xd9); s.WriteByte((byte)len); }
        else if (len <= ushort.MaxValue)
        {
            s.WriteByte(0xda);
            Span<byte> buf = stackalloc byte[2];
            BinaryPrimitives.WriteUInt16BigEndian(buf, (ushort)len);
            s.Write(buf);
        }
        else
        {
            s.WriteByte(0xdb);
            Span<byte> buf = stackalloc byte[4];
            BinaryPrimitives.WriteUInt32BigEndian(buf, (uint)len);
            s.Write(buf);
        }
        s.Write(bytes);
    }

    private static void WriteBinary(Stream s, byte[] bytes)
    {
        int len = bytes.Length;
        if (len <= byte.MaxValue) { s.WriteByte(0xc4); s.WriteByte((byte)len); }
        else if (len <= ushort.MaxValue)
        {
            s.WriteByte(0xc5);
            Span<byte> buf = stackalloc byte[2];
            BinaryPrimitives.WriteUInt16BigEndian(buf, (ushort)len);
            s.Write(buf);
        }
        else
        {
            s.WriteByte(0xc6);
            Span<byte> buf = stackalloc byte[4];
            BinaryPrimitives.WriteUInt32BigEndian(buf, (uint)len);
            s.Write(buf);
        }
        s.Write(bytes);
    }

    private static void WriteArrayHeader(Stream s, int count)
    {
        if (count <= 15) s.WriteByte((byte)(0x90 | count));
        else if (count <= ushort.MaxValue)
        {
            s.WriteByte(0xdc);
            Span<byte> buf = stackalloc byte[2];
            BinaryPrimitives.WriteUInt16BigEndian(buf, (ushort)count);
            s.Write(buf);
        }
        else
        {
            s.WriteByte(0xdd);
            Span<byte> buf = stackalloc byte[4];
            BinaryPrimitives.WriteUInt32BigEndian(buf, (uint)count);
            s.Write(buf);
        }
    }

    private static void WriteMapHeader(Stream s, int count)
    {
        if (count <= 15) s.WriteByte((byte)(0x80 | count));
        else if (count <= ushort.MaxValue)
        {
            s.WriteByte(0xde);
            Span<byte> buf = stackalloc byte[2];
            BinaryPrimitives.WriteUInt16BigEndian(buf, (ushort)count);
            s.Write(buf);
        }
        else
        {
            s.WriteByte(0xdf);
            Span<byte> buf = stackalloc byte[4];
            BinaryPrimitives.WriteUInt32BigEndian(buf, (uint)count);
            s.Write(buf);
        }
    }

    private static object? ReadValue(ReadOnlySpan<byte> data, ref int offset)
    {
        byte b = data[offset++];
        if (b <= 0x7f) return (long)b;
        if (b >= 0xe0) return (long)(sbyte)b;
        if ((b & 0xf0) == 0x80) return ReadMap(data, ref offset, b & 0x0f);
        if ((b & 0xf0) == 0x90) return ReadArray(data, ref offset, b & 0x0f);
        if ((b & 0xe0) == 0xa0) return ReadString(data, ref offset, b & 0x1f);

        return b switch
        {
            0xc0 => null,
            0xc2 => false,
            0xc3 => true,
            0xc4 => ReadBinary(data, ref offset, data[offset++]),
            0xc5 => ReadBinary(data, ref offset, ReadUInt16(data, ref offset)),
            0xc6 => ReadBinary(data, ref offset, checked((int)ReadUInt32(data, ref offset))),
            0xc7 => ReadExt(data, ref offset, data[offset++]),
            0xc8 => ReadExt(data, ref offset, ReadUInt16(data, ref offset)),
            0xc9 => ReadExt(data, ref offset, checked((int)ReadUInt32(data, ref offset))),
            0xca => (double)ReadFloat32(data, ref offset),
            0xcb => ReadFloat64(data, ref offset),
            0xcc => (long)data[offset++],
            0xcd => (long)ReadUInt16(data, ref offset),
            0xce => (long)ReadUInt32(data, ref offset),
            0xcf => ReadUInt64Value(data, ref offset),
            0xd0 => (long)(sbyte)data[offset++],
            0xd1 => (long)ReadInt16(data, ref offset),
            0xd2 => (long)ReadInt32(data, ref offset),
            0xd3 => ReadInt64(data, ref offset),
            0xd4 => ReadExt(data, ref offset, 1),
            0xd5 => ReadExt(data, ref offset, 2),
            0xd6 => ReadExt(data, ref offset, 4),
            0xd7 => ReadExt(data, ref offset, 8),
            0xd8 => ReadExt(data, ref offset, 16),
            0xd9 => ReadString(data, ref offset, data[offset++]),
            0xda => ReadString(data, ref offset, ReadUInt16(data, ref offset)),
            0xdb => ReadString(data, ref offset, checked((int)ReadUInt32(data, ref offset))),
            0xdc => ReadArray(data, ref offset, ReadUInt16(data, ref offset)),
            0xdd => ReadArray(data, ref offset, checked((int)ReadUInt32(data, ref offset))),
            0xde => ReadMap(data, ref offset, ReadUInt16(data, ref offset)),
            0xdf => ReadMap(data, ref offset, checked((int)ReadUInt32(data, ref offset))),
            _ => throw new InvalidDataException($"Unknown MessagePack format byte: 0x{b:x2}")
        };
    }

    private static Dictionary<string, object?> ReadMap(ReadOnlySpan<byte> data, ref int offset, int count)
    {
        var dict = new Dictionary<string, object?>(count, StringComparer.Ordinal);
        for (int i = 0; i < count; i++)
        {
            var rawKey = ReadValue(data, ref offset);
            string key = rawKey?.ToString() ?? string.Empty;
            dict[key] = ReadValue(data, ref offset);
        }
        return dict;
    }

    private static List<object?> ReadArray(ReadOnlySpan<byte> data, ref int offset, int count)
    {
        var list = new List<object?>(count);
        for (int i = 0; i < count; i++) list.Add(ReadValue(data, ref offset));
        return list;
    }

    private static string ReadString(ReadOnlySpan<byte> data, ref int offset, int len)
    {
        string result = Encoding.UTF8.GetString(data.Slice(offset, len));
        offset += len;
        return result;
    }

    private static byte[] ReadBinary(ReadOnlySpan<byte> data, ref int offset, int len)
    {
        byte[] result = data.Slice(offset, len).ToArray();
        offset += len;
        return result;
    }

    private static object ReadExt(ReadOnlySpan<byte> data, ref int offset, int len)
    {
        sbyte extType = (sbyte)data[offset++];
        var payload = data.Slice(offset, len);
        offset += len;

        if (extType == -1)
        {
            if (len == 4)
            {
                uint seconds = BinaryPrimitives.ReadUInt32BigEndian(payload);
                return DateTimeOffset.FromUnixTimeSeconds(seconds);
            }
            if (len == 8)
            {
                ulong packed = BinaryPrimitives.ReadUInt64BigEndian(payload);
                long nanos = (long)(packed >> 34);
                long seconds = (long)(packed & 0x00000003_FFFFFFFFUL);
                return DateTimeOffset.FromUnixTimeSeconds(seconds).AddTicks(nanos / 100);
            }
            if (len == 12)
            {
                uint nanos = BinaryPrimitives.ReadUInt32BigEndian(payload.Slice(0, 4));
                long seconds = BinaryPrimitives.ReadInt64BigEndian(payload.Slice(4, 8));
                return DateTimeOffset.FromUnixTimeSeconds(seconds).AddTicks(nanos / 100);
            }
        }

        return payload.ToArray();
    }

    private static ushort ReadUInt16(ReadOnlySpan<byte> d, ref int o) { ushort v = BinaryPrimitives.ReadUInt16BigEndian(d.Slice(o, 2)); o += 2; return v; }
    private static uint ReadUInt32(ReadOnlySpan<byte> d, ref int o) { uint v = BinaryPrimitives.ReadUInt32BigEndian(d.Slice(o, 4)); o += 4; return v; }
    private static object ReadUInt64Value(ReadOnlySpan<byte> d, ref int o) { ulong v = BinaryPrimitives.ReadUInt64BigEndian(d.Slice(o, 8)); o += 8; return v <= long.MaxValue ? (object)(long)v : v; }
    private static short ReadInt16(ReadOnlySpan<byte> d, ref int o) { short v = BinaryPrimitives.ReadInt16BigEndian(d.Slice(o, 2)); o += 2; return v; }
    private static int ReadInt32(ReadOnlySpan<byte> d, ref int o) { int v = BinaryPrimitives.ReadInt32BigEndian(d.Slice(o, 4)); o += 4; return v; }
    private static long ReadInt64(ReadOnlySpan<byte> d, ref int o) { long v = BinaryPrimitives.ReadInt64BigEndian(d.Slice(o, 8)); o += 8; return v; }
    private static float ReadFloat32(ReadOnlySpan<byte> d, ref int o) { float v = BinaryPrimitives.ReadSingleBigEndian(d.Slice(o, 4)); o += 4; return v; }
    private static double ReadFloat64(ReadOnlySpan<byte> d, ref int o) { double v = BinaryPrimitives.ReadDoubleBigEndian(d.Slice(o, 8)); o += 8; return v; }
}
