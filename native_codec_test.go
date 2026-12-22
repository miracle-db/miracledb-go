package miracledb

import (
	"encoding/hex"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestNativeCBORMatchesRFC8949Examples(t *testing.T) {
	cases := []struct {
		value any
		hex   string
	}{
		{int64(0), "00"}, {int64(23), "17"}, {int64(24), "1818"}, {int64(1000), "1903e8"},
		{int64(1_000_000), "1a000f4240"}, {int64(-1), "20"}, {int64(-1000), "3903e7"},
		{int64(math.MaxInt64), "1b7fffffffffffffff"}, {int64(math.MinInt64), "3b7fffffffffffffff"},
		{1.5, "fb3ff8000000000000"}, {false, "f4"}, {true, "f5"}, {nil, "f6"},
		{"", "60"}, {"IETF", "6449455446"}, {"\u00fc", "62c3bc"},
		{[]byte{1, 2, 3, 4}, "4401020304"},
		{[]any{int64(1), []any{int64(2), int64(3)}}, "8201820203"},
		{map[string]any{"a": int64(1)}, "a1616101"},
		{cborTag{0, "2013-03-21T20:04:00Z"}, "c074323031332d30332d32315432303a30343a30305a"},
	}
	for _, c := range cases {
		got, err := cborMarshal(c.value)
		if err != nil || hex.EncodeToString(got) != c.hex {
			t.Errorf("%v: got %x (%v), want %s", c.value, got, err, c.hex)
		}
		back, err := cborUnmarshal(got)
		if err != nil {
			t.Errorf("%v: decode: %v", c.value, err)
		}
		_ = back
	}
	for in, want := range map[string]any{
		"1bffffffffffffffff": uint64(math.MaxUint64),
		"f93c00":             1.0,
		"fa47c35000":         100000.0,
	} {
		data, _ := hex.DecodeString(in)
		got, err := cborUnmarshal(data)
		if err != nil || got != want {
			t.Errorf("%s: got %v (%v), want %v", in, got, err, want)
		}
	}
}

func TestNativeCBORRefusesMalformedInput(t *testing.T) {
	for in, message := range map[string]string{
		"5f42010243030405ff": "indefinite",
		"9f01ff":             "indefinite",
		"1903":               "truncated",
		"0000":               "trailing",
		"9affffffff":         "exceeds",
		"a10101":             "keys must be text",
		"3bffffffffffffffff": "below the 64-bit range",
	} {
		data, _ := hex.DecodeString(in)
		_, err := cborUnmarshal(data)
		if err == nil || !errors.Is(err, errCBOR) || !strings.Contains(err.Error(), message) {
			t.Errorf("%s: got %v, want %q", in, err, message)
		}
	}
	deep := append([]byte(strings.Repeat("\x81", cborMaxDepth+2)), 0)
	if _, err := cborUnmarshal(deep); err == nil || !strings.Contains(err.Error(), "deeply") {
		t.Errorf("deep nesting: %v", err)
	}
	// Items counted once: 120 000 one-element rows stay under the limit.
	rows := make([]any, 120_000)
	for i := range rows {
		rows[i] = []any{true}
	}
	data, _ := cborMarshal(map[string]any{"rows": rows})
	if _, err := cborUnmarshal(data); err != nil {
		t.Errorf("narrow rows: %v", err)
	}
}

func TestNativeFrames(t *testing.T) {
	data, err := encodeFrame(kindComplete, 3, map[string]any{"tag": "SELECT"})
	if err != nil {
		t.Fatal(err)
	}
	length, err := frameLength(data[:4], 1<<20)
	if err != nil || int(length) != len(data)-4 {
		t.Fatalf("length %d %v", length, err)
	}
	f, err := parseFrame(data[4:])
	if err != nil || f.kind != kindComplete || f.stream != 3 || f.flags != frameEnd {
		t.Fatalf("frame %+v %v", f, err)
	}
	if _, err := frameLength([]byte{0x40, 0, 0, 0}, 1024); err == nil {
		t.Error("oversized frame accepted")
	}
	bad := append([]byte(nil), data[4:]...)
	bad[5] = 0x02
	if _, err := parseFrame(bad); err == nil {
		t.Error("reserved flags accepted")
	}
}

func TestNativeScramMatchesRFC7677(t *testing.T) {
	c, err := newScramClient(scramPlain, "pencil", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	c.nonce = "rOprNGfwEbeRWgbNEkqO"
	c.firstBare = []byte("n=user,r=rOprNGfwEbeRWgbNEkqO")
	final, err := c.final([]byte("r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"))
	if err != nil {
		t.Fatal(err)
	}
	want := "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
	if string(final) != want {
		t.Fatalf("client final %s", final)
	}
	if err := c.verify([]byte("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")); err != nil {
		t.Fatal(err)
	}
	if err := c.verify([]byte("v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")); err == nil {
		t.Fatal("wrong server signature accepted")
	}
}

func TestNativeScramRefusesHostileServerFirst(t *testing.T) {
	c, _ := newScramClient(scramPlain, "pw", nil, false)
	for _, message := range []string{
		"r=other,s=AAAA,i=4096",
		"r=" + c.nonce + ",s=AAAA,i=4096",
		"r=" + c.nonce + "x,s=AAAA,i=10000000",
		"r=" + c.nonce + "x,s=AAAA,i=1024",
		"m=ext,r=" + c.nonce + "x,s=AAAA,i=4096",
		"garbage",
	} {
		if _, err := c.final([]byte(message)); err == nil {
			t.Errorf("%q accepted", message)
		}
	}
}

func TestNativeScramRefusesServerFinalWithoutProof(t *testing.T) {
	c, _ := newScramClient(scramPlain, "pw", nil, false)
	if err := c.verify([]byte("v=")); err == nil {
		t.Fatal("server-final before the proof accepted")
	}
	if err := checkRequireAuth("!none", "none"); err == nil {
		t.Error("require_auth=!none accepted no authentication")
	}
	if err := checkRequireAuth("scram-sha-256", "scram-sha-256"); err != nil {
		t.Error(err)
	}
}

func TestNativeScramMechanismAndFlags(t *testing.T) {
	both := []string{scramPlus, scramPlain}
	for _, c := range []struct {
		offered []string
		binding []byte
		mode    string
		want    string
	}{
		{both, []byte{1}, "prefer", scramPlus},
		{both, []byte{1}, "disable", scramPlain},
		{both, nil, "prefer", scramPlain},
	} {
		got, err := chooseScramMechanism(c.offered, c.binding, c.mode)
		if err != nil || got != c.want {
			t.Errorf("%v %s: %s %v", c.offered, c.mode, got, err)
		}
	}
	if _, err := chooseScramMechanism([]string{scramPlain}, []byte{1}, "require"); err == nil {
		t.Error("require without PLUS accepted")
	}
	for bindCapable, prefix := range map[bool]string{true: "y,,", false: "n,,"} {
		c, _ := newScramClient(scramPlain, "pw", nil, bindCapable)
		if !strings.HasPrefix(string(c.first()), prefix) {
			t.Errorf("bindCapable=%v: %s", bindCapable, c.first())
		}
	}
	plus, _ := newScramClient(scramPlus, "pw", []byte{1}, true)
	if !strings.HasPrefix(string(plus.first()), "p=tls-server-end-point,,") {
		t.Errorf("plus: %s", plus.first())
	}
	// Refused by SASLprep (unassigned in Unicode 3.2): used as is, like the server.
	if saslPrep("\u216b\U0001F600") != "\u216b\U0001F600" || saslPrep("\u216b") != "XII" {
		t.Error("saslPrep fallback")
	}
	if saslPrep("I\u00adX") != "IX" || saslPrep("\u00aa") != "a" || saslPrep("a\u00a0b") != "a b" {
		t.Error("saslPrep")
	}
}

func decodeLikePgx(t *testing.T, typeName string, v any) any {
	t.Helper()
	m := pgtype.NewMap()
	got, err := decodeNativeValue(m, nativeOID(typeName), nativeText(typeName, v))
	if err != nil {
		t.Fatalf("%s %v: %v", typeName, v, err)
	}
	return got
}

func TestNativeValuesDecodeWithPgxCodecs(t *testing.T) {
	if got := decodeLikePgx(t, "int64", int64(9007199254740993)); got != int64(9007199254740993) {
		t.Errorf("int64 %v", got)
	}
	if got := decodeLikePgx(t, "int32", int64(42)); got != int32(42) {
		t.Errorf("int32 %T %v", got, got)
	}
	if got := decodeLikePgx(t, "bool", true); got != true {
		t.Errorf("bool %v", got)
	}
	if got := decodeLikePgx(t, "string", "x"); got != "x" {
		t.Errorf("string %v", got)
	}
	if got := decodeLikePgx(t, "bytes", []byte{0xde, 0xad}).([]byte); hex.EncodeToString(got) != "dead" {
		t.Errorf("bytes %x", got)
	}
	if got := decodeLikePgx(t, "uuid", []byte{0x6f, 0x1d, 0x2a, 0x3b, 0x4c, 0x5d, 0x4e, 0x6f, 0x8a, 0x9b, 0x0c, 0x1d, 0x2e, 0x3f, 0x4a, 0x5b}); got != [16]byte{0x6f, 0x1d, 0x2a, 0x3b, 0x4c, 0x5d, 0x4e, 0x6f, 0x8a, 0x9b, 0x0c, 0x1d, 0x2e, 0x3f, 0x4a, 0x5b} {
		t.Errorf("uuid %v", got)
	}
	micros := time.Date(2026, 10, 26, 12, 54, 56, 789123000, time.UTC).UnixMicro()
	if got := decodeLikePgx(t, "timestamp", micros).(time.Time); !got.Equal(time.UnixMicro(micros)) {
		t.Errorf("timestamp %v", got)
	}
	if got := decodeLikePgx(t, "timestamp", int64(-1)).(time.Time); !got.Equal(time.UnixMicro(-1)) {
		t.Errorf("negative timestamp %v", got)
	}
	if got := decodeLikePgx(t, "date", int64(0)).(time.Time); got.Format("2006-01-02") != "1970-01-01" {
		t.Errorf("date %v", got)
	}
	if got := decodeLikePgx(t, "text_array", []any{"a", "b c", "q\"t"}).([]any); len(got) != 3 || got[2] != "q\"t" {
		t.Errorf("text_array %v", got)
	}
	if got := decodeLikePgx(t, "json", `{"a":[1]}`).(map[string]any); got["a"] == nil {
		t.Errorf("json %v", got)
	}
	if got, ok := decodeLikePgx(t, "decimal", "12.50").(pgtype.Numeric); !ok || !got.Valid {
		t.Errorf("decimal %v", got)
	}
	if got := decodeLikePgx(t, "int64", nil); got != nil {
		t.Errorf("null %v", got)
	}
	for micros, want := range map[int64]string{
		0:         "1970-01-01 00:00:00",
		-1:        "1969-12-31 23:59:59.999999",
		1_500_000: "1970-01-01 00:00:01.5",
	} {
		if got := timestampText(micros, false); got != want {
			t.Errorf("%d: %s, want %s", micros, got, want)
		}
	}
	if got := timestampText(-62_135_596_800_000_001, true); got != "0001-12-31 23:59:59.999999+00 BC" {
		t.Errorf("BC: %s", got)
	}
	if floatText(math.Copysign(0, -1)) != "-0" || floatText(math.Inf(-1)) != "-Infinity" || floatText(math.NaN()) != "NaN" {
		t.Error("floatText")
	}
}

func TestNativeParametersAndPorts(t *testing.T) {
	m := pgtype.NewMap()
	at := time.Date(2026, 10, 26, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		in   any
		want any
	}{
		{7, 7}, {int64(-3), int64(-3)}, {1.5, 1.5}, {"x", "x"}, {true, true}, {nil, nil},
		{at, cborTag{0, "2026-10-26T12:00:00Z"}},
		{[]int64{1, 2}, "{1,2}"},
	} {
		got, err := encodeNativeParam(m, c.in)
		if err != nil || !equalParam(got, c.want) {
			t.Errorf("%v: got %v (%v), want %v", c.in, got, err, c.want)
		}
	}
	for dsn, want := range map[string]bool{
		"postgres://u@h:1234/db":             true,
		"postgres://u@h/db?port=5":           true,
		"postgres://u@h1,h2:9/db":            true,
		"postgres://u@h/db":                  false,
		"host=h port=99 user=u":              true,
		"host=h port='77'":                   true,
		"host=h user=u":                      false,
		"host=h password='s3cret port=5432'": false,
		"host=h password=a\\ port=5432":      false,
	} {
		if got := explicitPort(dsn); got != want {
			t.Errorf("%s: %v, want %v", dsn, got, want)
		}
	}
	if !isLoopbackHost("127.0.0.1") || !isLoopbackHost("::1") || !isLoopbackHost("localhost") || isLoopbackHost("10.0.0.1") {
		t.Error("isLoopbackHost")
	}
}

func equalParam(a, b any) bool {
	switch x := a.(type) {
	case cborTag:
		y, ok := b.(cborTag)
		return ok && x.Tag == y.Tag && x.Value == y.Value
	default:
		return a == b
	}
}
