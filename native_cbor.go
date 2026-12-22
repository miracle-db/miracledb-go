package miracledb

// CBOR (RFC 8949) subset of the MiracleDB native protocol, and its frames.
// Encoder: nil, bool, integers (64-bit), float64, string, []byte, []any,
// map[string]any and cborTag. Decoder: every definite-length item the
// server sends; indefinite lengths are refused like the server does. Limits
// mirror the server's (64 levels, 262 144 items per message, each counted
// once; lengths never exceed the remaining input).

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
)

const (
	cborMaxDepth   = 64
	cborMaxItems   = 1 << 18
	frameEnd       = 0x01
	frameFixed     = 6 // type + stream + flags
	preAuthMaxSize = 16 << 10
)

// cborTag is a tagged CBOR item (parameters only).
type cborTag struct {
	Tag   uint64
	Value any
}

var errCBOR = errors.New("native protocol")

func cborErrorf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errCBOR, fmt.Sprintf(format, args...))
}

func cborHead(out []byte, major byte, value uint64) []byte {
	switch {
	case value < 24:
		return append(out, major<<5|byte(value))
	case value <= math.MaxUint8:
		return append(out, major<<5|24, byte(value))
	case value <= math.MaxUint16:
		return binary.BigEndian.AppendUint16(append(out, major<<5|25), uint16(value))
	case value <= math.MaxUint32:
		return binary.BigEndian.AppendUint32(append(out, major<<5|26), uint32(value))
	default:
		return binary.BigEndian.AppendUint64(append(out, major<<5|27), value)
	}
}

func cborInt(out []byte, value int64) []byte {
	if value >= 0 {
		return cborHead(out, 0, uint64(value))
	}
	return cborHead(out, 1, uint64(-(value + 1)))
}

func cborEncode(out []byte, value any, depth int) ([]byte, error) {
	if depth > cborMaxDepth {
		return nil, cborErrorf("value nested too deeply")
	}
	switch v := value.(type) {
	case nil:
		return append(out, 0xf6), nil
	case bool:
		if v {
			return append(out, 0xf5), nil
		}
		return append(out, 0xf4), nil
	case int:
		return cborInt(out, int64(v)), nil
	case int8:
		return cborInt(out, int64(v)), nil
	case int16:
		return cborInt(out, int64(v)), nil
	case int32:
		return cborInt(out, int64(v)), nil
	case int64:
		return cborInt(out, v), nil
	case uint8:
		return cborHead(out, 0, uint64(v)), nil
	case uint16:
		return cborHead(out, 0, uint64(v)), nil
	case uint32:
		return cborHead(out, 0, uint64(v)), nil
	case uint64:
		return cborHead(out, 0, v), nil
	case uint:
		return cborHead(out, 0, uint64(v)), nil
	case float32:
		return binary.BigEndian.AppendUint64(append(out, 0xfb), math.Float64bits(float64(v))), nil
	case float64:
		return binary.BigEndian.AppendUint64(append(out, 0xfb), math.Float64bits(v)), nil
	case string:
		return append(cborHead(out, 3, uint64(len(v))), v...), nil
	case []byte:
		return append(cborHead(out, 2, uint64(len(v))), v...), nil
	case []any:
		out = cborHead(out, 4, uint64(len(v)))
		var err error
		for _, item := range v {
			if out, err = cborEncode(out, item, depth+1); err != nil {
				return nil, err
			}
		}
		return out, nil
	case []string:
		out = cborHead(out, 4, uint64(len(v)))
		for _, item := range v {
			out = append(cborHead(out, 3, uint64(len(item))), item...)
		}
		return out, nil
	case map[string]any:
		keys := make([]string, 0, len(v))
		for key := range v {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		out = cborHead(out, 5, uint64(len(keys)))
		var err error
		for _, key := range keys {
			out = append(cborHead(out, 3, uint64(len(key))), key...)
			if out, err = cborEncode(out, v[key], depth+1); err != nil {
				return nil, err
			}
		}
		return out, nil
	case cborTag:
		out = cborHead(out, 6, v.Tag)
		return cborEncode(out, v.Value, depth+1)
	default:
		return nil, cborErrorf("cannot encode %T", value)
	}
}

func cborMarshal(value any) ([]byte, error) {
	return cborEncode(nil, value, 0)
}

type cborReader struct {
	data  []byte
	pos   int
	items int
}

func (r *cborReader) take(n uint64) ([]byte, error) {
	if n > uint64(len(r.data)-r.pos) {
		return nil, cborErrorf("truncated CBOR item")
	}
	out := r.data[r.pos : r.pos+int(n)]
	r.pos += int(n)
	return out, nil
}

func (r *cborReader) argument(info byte) (uint64, error) {
	switch {
	case info < 24:
		return uint64(info), nil
	case info == 24:
		b, err := r.take(1)
		if err != nil {
			return 0, err
		}
		return uint64(b[0]), nil
	case info == 25:
		b, err := r.take(2)
		if err != nil {
			return 0, err
		}
		return uint64(binary.BigEndian.Uint16(b)), nil
	case info == 26:
		b, err := r.take(4)
		if err != nil {
			return 0, err
		}
		return uint64(binary.BigEndian.Uint32(b)), nil
	case info == 27:
		b, err := r.take(8)
		if err != nil {
			return 0, err
		}
		return binary.BigEndian.Uint64(b), nil
	case info == 31:
		return 0, cborErrorf("indefinite-length CBOR items are not allowed")
	default:
		return 0, cborErrorf("reserved CBOR additional information %d", info)
	}
}

// length of a string or container: never more than the remaining input
// (every byte, character or element takes at least one byte).
func (r *cborReader) length(info byte) (uint64, error) {
	n, err := r.argument(info)
	if err != nil {
		return 0, err
	}
	if n > uint64(len(r.data)-r.pos) {
		return 0, cborErrorf("CBOR length exceeds the message")
	}
	return n, nil
}

func (r *cborReader) item(depth int) (any, error) {
	if depth > cborMaxDepth {
		return nil, cborErrorf("CBOR nested too deeply")
	}
	r.items++
	if r.items > cborMaxItems {
		return nil, cborErrorf("too many CBOR items in one message")
	}
	head, err := r.take(1)
	if err != nil {
		return nil, err
	}
	major, info := head[0]>>5, head[0]&0x1f
	switch major {
	case 0:
		n, err := r.argument(info)
		if err != nil {
			return nil, err
		}
		if n <= math.MaxInt64 {
			return int64(n), nil
		}
		return n, nil
	case 1:
		n, err := r.argument(info)
		if err != nil {
			return nil, err
		}
		if n > math.MaxInt64 {
			return nil, cborErrorf("negative integer below the 64-bit range")
		}
		return -1 - int64(n), nil
	case 2:
		n, err := r.length(info)
		if err != nil {
			return nil, err
		}
		b, err := r.take(n)
		if err != nil {
			return nil, err
		}
		return append([]byte(nil), b...), nil
	case 3:
		n, err := r.length(info)
		if err != nil {
			return nil, err
		}
		b, err := r.take(n)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	case 4:
		n, err := r.length(info)
		if err != nil {
			return nil, err
		}
		// Capacity hint bounded: nested containers could otherwise each
		// claim the whole remaining length.
		out := make([]any, 0, min(n, 1024))
		for i := uint64(0); i < n; i++ {
			v, err := r.item(depth + 1)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case 5:
		n, err := r.length(info)
		if err != nil {
			return nil, err
		}
		out := make(map[string]any, min(n, 64))
		for i := uint64(0); i < n; i++ {
			key, err := r.item(depth + 1)
			if err != nil {
				return nil, err
			}
			name, ok := key.(string)
			if !ok {
				return nil, cborErrorf("CBOR map keys must be text")
			}
			if out[name], err = r.item(depth + 1); err != nil {
				return nil, err
			}
		}
		return out, nil
	case 6:
		tag, err := r.argument(info)
		if err != nil {
			return nil, err
		}
		v, err := r.item(depth + 1)
		if err != nil {
			return nil, err
		}
		return cborTag{Tag: tag, Value: v}, nil
	default:
		switch info {
		case 20:
			return false, nil
		case 21:
			return true, nil
		case 22, 23:
			return nil, nil
		case 25:
			b, err := r.take(2)
			if err != nil {
				return nil, err
			}
			return halfToFloat(binary.BigEndian.Uint16(b)), nil
		case 26:
			b, err := r.take(4)
			if err != nil {
				return nil, err
			}
			return float64(math.Float32frombits(binary.BigEndian.Uint32(b))), nil
		case 27:
			b, err := r.take(8)
			if err != nil {
				return nil, err
			}
			return math.Float64frombits(binary.BigEndian.Uint64(b)), nil
		case 31:
			return nil, cborErrorf("indefinite-length CBOR items are not allowed")
		default:
			return nil, cborErrorf("unsupported CBOR simple value %d", info)
		}
	}
}

func halfToFloat(half uint16) float64 {
	exponent := int(half>>10) & 0x1f
	fraction := float64(half & 0x3ff)
	sign := 1.0
	if half&0x8000 != 0 {
		sign = -1
	}
	switch exponent {
	case 0:
		return sign * math.Ldexp(fraction, -24)
	case 0x1f:
		if fraction != 0 {
			return math.NaN()
		}
		return sign * math.Inf(1)
	default:
		return sign * math.Ldexp(fraction+1024, exponent-25)
	}
}

// cborUnmarshal decodes exactly one item filling data.
func cborUnmarshal(data []byte) (any, error) {
	r := &cborReader{data: data}
	v, err := r.item(0)
	if err != nil {
		return nil, err
	}
	if r.pos != len(data) {
		return nil, cborErrorf("trailing bytes after the CBOR item")
	}
	return v, nil
}

type frame struct {
	kind   byte
	stream uint32
	flags  byte
	body   []byte
}

func encodeFrame(kind byte, stream uint32, body any) ([]byte, error) {
	payload, err := cborMarshal(body)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, 10+len(payload))
	out = binary.BigEndian.AppendUint32(out, uint32(frameFixed+len(payload)))
	out = append(out, kind)
	out = binary.BigEndian.AppendUint32(out, stream)
	out = append(out, frameEnd)
	return append(out, payload...), nil
}

// frameHeader validates a frame's 4-byte length before its body is read.
func frameLength(header []byte, max uint32) (uint32, error) {
	length := binary.BigEndian.Uint32(header)
	if length > max {
		return 0, cborErrorf("frame of %d bytes exceeds the %d-byte limit", length, max)
	}
	if length < frameFixed {
		return 0, cborErrorf("frame length %d is shorter than its header", length)
	}
	return length, nil
}

func parseFrame(payload []byte) (frame, error) {
	flags := payload[5]
	if flags&^frameEnd != 0 {
		return frame{}, cborErrorf("frame sets reserved flags")
	}
	return frame{
		kind:   payload[0],
		stream: binary.BigEndian.Uint32(payload[1:5]),
		flags:  flags,
		body:   payload[6:],
	}, nil
}
