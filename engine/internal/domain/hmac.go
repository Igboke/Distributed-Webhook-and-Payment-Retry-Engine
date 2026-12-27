package domain

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"hash"
	"strings"
)

// PayloadHash returns the lowercase hex SHA-256 fingerprint of the exact raw body.
func PayloadHash(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

// VerifySignature checks a webhook signature against the shared secret.
//
//   - paystack: hex(HMAC-SHA512(body, secret)) in X-Paystack-Signature
//   - stripe:   hex(HMAC-SHA256(body, secret)) in X-Signature, optionally prefixed
//     with "sha256=" (the prefix Stripe uses in its own documentation).
//
// Comparison is constant time. An empty secret or malformed hex never verifies.
func VerifySignature(provider Provider, body []byte, signatureHeader, secret string) bool {
	if secret == "" {
		return false
	}
	providedHex := strings.TrimSpace(signatureHeader)
	if providedHex == "" {
		return false
	}

	var newMAC func() hash.Hash
	switch provider {
	case ProviderPaystack:
		newMAC = func() hash.Hash { return hmac.New(sha512.New, []byte(secret)) }
	case ProviderStripe:
		if len(providedHex) >= len("sha256=") && strings.EqualFold(providedHex[:len("sha256=")], "sha256=") {
			providedHex = providedHex[len("sha256="):]
		}
		newMAC = func() hash.Hash { return hmac.New(sha256.New, []byte(secret)) }
	default:
		return false
	}

	provided, err := hex.DecodeString(providedHex)
	if err != nil {
		return false
	}
	mac := newMAC()
	mac.Write(body)
	return hmac.Equal(provided, mac.Sum(nil))
}
