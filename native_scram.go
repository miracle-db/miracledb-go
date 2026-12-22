package miracledb

// SCRAM-SHA-256 and SCRAM-SHA-256-PLUS client (RFC 5802, RFC 7677) for the
// native protocol, with tls-server-end-point channel binding (RFC 5929).
// Over pgwire pgx runs SCRAM; the native transport does it here. The
// server's signature is always verified.

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"strconv"
	"strings"

	"unicode"

	"golang.org/x/text/unicode/bidi"
	"golang.org/x/text/unicode/norm"
)

const (
	scramPlain = "SCRAM-SHA-256"
	scramPlus  = "SCRAM-SHA-256-PLUS"
	// PBKDF2 bounds of the server's verifiers (miracledb-core
	// SCRAM_SHA_256_DEFAULT_ITERATIONS..SCRAM_SHA_256_MAX_ITERATIONS):
	// below is a weakened exchange, above lets a hostile server pin the CPU.
	scramMinIterations = 4096
	scramMaxIterations = 1_000_000
)

var errScram = errors.New("SCRAM authentication")

// saslPrep is SASLprep (RFC 4013) as the server applies it: mapping
// (non-ASCII spaces to U+0020, "mapped to nothing" removed), NFKC, then the
// prohibited-output, bidirectional and unassigned checks; a password that
// fails them is used as is (like the server and libpq).
func saslPrep(password string) string {
	if prepared, ok := saslPrepStrict(password); ok {
		return prepared
	}
	return password
}

func saslPrepStrict(password string) (string, bool) {
	var b strings.Builder
	for _, r := range password {
		switch {
		case r == 0x00A0 || r == 0x1680 || (r >= 0x2000 && r <= 0x200B) ||
			r == 0x202F || r == 0x205F || r == 0x3000:
			b.WriteRune(' ')
		case r == 0x00AD || r == 0x034F || r == 0x1806 || (r >= 0x180B && r <= 0x180D) ||
			r == 0x200C || r == 0x200D || r == 0x2060 || (r >= 0xFE00 && r <= 0xFE0F) ||
			r == 0xFEFF:
		default:
			b.WriteRune(r)
		}
	}
	prepared := norm.NFKC.String(b.String())
	randAL, l := false, false
	runes := []rune(prepared)
	for _, r := range runes {
		if saslProhibited(r) || unassignedIn32(r) {
			return "", false
		}
		props, _ := bidi.LookupRune(r)
		switch props.Class() {
		case bidi.R, bidi.AL:
			randAL = true
		case bidi.L:
			l = true
		}
	}
	if randAL {
		first, _ := bidi.LookupRune(runes[0])
		last, _ := bidi.LookupRune(runes[len(runes)-1])
		isRandAL := func(p bidi.Properties) bool { return p.Class() == bidi.R || p.Class() == bidi.AL }
		if l || !isRandAL(first) || !isRandAL(last) {
			return "", false
		}
	}
	return prepared, true
}

// saslProhibited: RFC 3454 tables C.1.2 to C.9 (C.1.1 ASCII space allowed).
func saslProhibited(r rune) bool {
	switch {
	case r < 0x20 || r == 0x7F, // C.2.1
		r >= 0x80 && r <= 0x9F, r == 0x06DD, r == 0x070F, r == 0x180E, r == 0x200C, r == 0x200D,
		r == 0x2028, r == 0x2029, r >= 0x2060 && r <= 0x2063, r >= 0x206A && r <= 0x206F,
		r == 0xFEFF, r >= 0xFFF9 && r <= 0xFFFC, r >= 0x1D173 && r <= 0x1D17A, // C.2.2
		r >= 0xE000 && r <= 0xF8FF, r >= 0xF0000 && r <= 0xFFFFD, r >= 0x100000 && r <= 0x10FFFD, // C.3
		r >= 0xFDD0 && r <= 0xFDEF, r&0xFFFE == 0xFFFE, // C.4
		r >= 0xD800 && r <= 0xDFFF,                                                     // C.5
		r == 0xFFFD,                                                                    // C.6 (FFF9-FFFC above)
		r >= 0x2FF0 && r <= 0x2FFB,                                                     // C.7
		r == 0x0340, r == 0x0341, r == 0x200E, r == 0x200F, r >= 0x202A && r <= 0x202E, // C.8
		r == 0xE0001, r >= 0xE0020 && r <= 0xE007F: // C.9
		return true
	}
	// C.1.2: non-ASCII spaces were mapped to U+0020; any left are prohibited.
	return r != ' ' && unicode.Is(unicode.Zs, r)
}

// unassignedIn32 approximates RFC 3454 table A.1 (unassigned in Unicode
// 3.2): unassigned today, or outside the supplementary blocks Unicode 3.2
// had. BMP characters added after 3.2 are not detected.
func unassignedIn32(r rune) bool {
	if !unicode.In(r, unicode.L, unicode.M, unicode.N, unicode.P, unicode.S, unicode.Z, unicode.C) {
		return true
	}
	if r < 0x10000 {
		return false
	}
	for _, block := range [][2]rune{
		{0x10300, 0x1034F}, {0x10400, 0x1044F}, {0x1D000, 0x1D1FF}, {0x1D400, 0x1D7FF},
		{0x20000, 0x2A6DF}, {0x2F800, 0x2FA1F}, {0xE0000, 0xE007F}, {0xF0000, 0x10FFFF},
	} {
		if r >= block[0] && r <= block[1] {
			return false
		}
	}
	return true
}

func pbkdf2SHA256(password, salt []byte, iterations int) []byte {
	mac := hmac.New(sha256.New, password)
	mac.Write(salt)
	mac.Write([]byte{0, 0, 0, 1})
	u := mac.Sum(nil)
	out := append([]byte(nil), u...)
	for i := 1; i < iterations; i++ {
		mac.Reset()
		mac.Write(u)
		u = mac.Sum(u[:0])
		for j := range out {
			out[j] ^= u[j]
		}
	}
	return out
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return mac.Sum(nil)
}

// tlsServerEndPoint is the channel binding data of the server certificate:
// its hash with the hash of its signature algorithm (MD5 and SHA-1 promoted
// to SHA-256), nil when the algorithm defines none (Ed25519, RSA-PSS…).
func tlsServerEndPoint(der []byte) []byte {
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil
	}
	var h hash.Hash
	switch cert.SignatureAlgorithm {
	case x509.MD5WithRSA, x509.SHA1WithRSA, x509.SHA256WithRSA, x509.ECDSAWithSHA1,
		x509.ECDSAWithSHA256, x509.DSAWithSHA1, x509.DSAWithSHA256:
		h = sha256.New()
	case x509.SHA384WithRSA, x509.ECDSAWithSHA384:
		h = sha512.New384()
	case x509.SHA512WithRSA, x509.ECDSAWithSHA512:
		h = sha512.New()
	default:
		return nil
	}
	h.Write(der)
	return h.Sum(nil)
}

// chooseScramMechanism follows libpq's channel_binding: -PLUS whenever
// offered and bindable unless disabled; plain otherwise.
func chooseScramMechanism(offered []string, binding []byte, channelBinding string) (string, error) {
	has := func(name string) bool {
		for _, m := range offered {
			if m == name {
				return true
			}
		}
		return false
	}
	if channelBinding != "disable" && binding != nil && has(scramPlus) {
		return scramPlus, nil
	}
	if channelBinding == "require" {
		return "", fmt.Errorf("%w: channel_binding=require but SCRAM-SHA-256-PLUS is not available", errScram)
	}
	if has(scramPlain) {
		return scramPlain, nil
	}
	if has(scramPlus) {
		return "", fmt.Errorf("%w: the server only offers SCRAM-SHA-256-PLUS: connect over TLS", errScram)
	}
	return "", fmt.Errorf("%w: no supported mechanism in %v", errScram, offered)
}

type scramClient struct {
	gs2             []byte
	binding         []byte
	password        []byte
	nonce           string
	firstBare       []byte
	serverSignature []byte
}

// newScramClient: bindCapable selects "y" (could bind, server offered no
// -PLUS: lets it detect a downgrade) or "n" for the plain mechanism.
func newScramClient(mechanism, password string, binding []byte, bindCapable bool) (*scramClient, error) {
	c := &scramClient{password: []byte(saslPrep(password))}
	switch {
	case mechanism == scramPlus:
		if binding == nil {
			return nil, fmt.Errorf("%w: SCRAM-SHA-256-PLUS needs TLS channel binding data", errScram)
		}
		c.gs2 = []byte("p=tls-server-end-point,,")
		c.binding = binding
	case bindCapable:
		c.gs2 = []byte("y,,")
	default:
		c.gs2 = []byte("n,,")
	}
	raw := make([]byte, 18)
	if _, err := rand.Read(raw); err != nil {
		return nil, err
	}
	c.nonce = base64.StdEncoding.EncodeToString(raw)
	c.firstBare = []byte("n=,r=" + c.nonce)
	return c, nil
}

func (c *scramClient) first() []byte {
	return append(append([]byte(nil), c.gs2...), c.firstBare...)
}

func (c *scramClient) final(serverFirst []byte) ([]byte, error) {
	if strings.HasPrefix(string(serverFirst), "m=") {
		return nil, fmt.Errorf("%w: server-first carries an unsupported mandatory extension", errScram)
	}
	attrs := map[string]string{}
	for _, part := range strings.Split(string(serverFirst), ",") {
		if key, value, ok := strings.Cut(part, "="); ok {
			attrs[key] = value
		}
	}
	nonce := attrs["r"]
	salt, err := base64.StdEncoding.DecodeString(attrs["s"])
	if err != nil || nonce == "" || attrs["s"] == "" {
		return nil, fmt.Errorf("%w: malformed server-first message", errScram)
	}
	iterations, err := strconv.Atoi(attrs["i"])
	if err != nil || iterations < scramMinIterations || iterations > scramMaxIterations {
		return nil, fmt.Errorf("%w: iteration count %q out of range", errScram, attrs["i"])
	}
	if !strings.HasPrefix(nonce, c.nonce) || len(nonce) == len(c.nonce) {
		return nil, fmt.Errorf("%w: server nonce does not extend the client nonce", errScram)
	}
	salted := pbkdf2SHA256(c.password, salt, iterations)
	clientKey := hmacSHA256(salted, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)
	channel := base64.StdEncoding.EncodeToString(append(append([]byte(nil), c.gs2...), c.binding...))
	withoutProof := []byte("c=" + channel + ",r=" + nonce)
	authMessage := make([]byte, 0, len(c.firstBare)+len(serverFirst)+len(withoutProof)+2)
	authMessage = append(append(append(append(append(authMessage, c.firstBare...), ','), serverFirst...), ','), withoutProof...)
	signature := hmacSHA256(storedKey[:], authMessage)
	proof := make([]byte, len(clientKey))
	for i := range clientKey {
		proof[i] = clientKey[i] ^ signature[i]
	}
	c.serverSignature = hmacSHA256(hmacSHA256(salted, []byte("Server Key")), authMessage)
	return append(withoutProof, []byte(",p="+base64.StdEncoding.EncodeToString(proof))...), nil
}

func (c *scramClient) verify(serverFinal []byte) error {
	if c.serverSignature == nil {
		return fmt.Errorf("%w: server-final before the client proof", errScram)
	}
	text := string(serverFinal)
	if strings.HasPrefix(text, "e=") {
		return fmt.Errorf("%w: server error %s", errScram, text[2:])
	}
	value, ok := strings.CutPrefix(text, "v=")
	if !ok {
		return fmt.Errorf("%w: malformed server-final message", errScram)
	}
	value, _, _ = strings.Cut(value, ",")
	signature, err := base64.StdEncoding.DecodeString(value)
	if err != nil || len(signature) == 0 || subtle.ConstantTimeCompare(signature, c.serverSignature) != 1 {
		return fmt.Errorf("%w: server signature mismatch: the server does not know the password", errScram)
	}
	return nil
}
