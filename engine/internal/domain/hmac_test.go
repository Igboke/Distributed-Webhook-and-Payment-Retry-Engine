package domain

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"strings"
	"testing"
)

const testSecret = "whsec_test_secret"

func signSHA512(body []byte, secret string) string {
	mac := hmac.New(sha512.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func signSHA256(body []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func TestVerifySignature(t *testing.T) {
	body := []byte(`{"event":"charge.success","data":{"id":1}}`)
	paystackValid := signSHA512(body, testSecret)
	stripeValid := signSHA256(body, testSecret)
	tampered := []byte(`{"event":"charge.success","data":{"id":2}}`)

	tests := []struct {
		name      string
		provider  Provider
		body      []byte
		header    string
		secret    string
		wantValid bool
	}{
		{"paystack valid", ProviderPaystack, body, paystackValid, testSecret, true},
		{"paystack uppercase hex accepted", ProviderPaystack, body, strings.ToUpper(paystackValid), testSecret, true},
		{"paystack surrounding whitespace trimmed", ProviderPaystack, body, "  " + paystackValid + "\n", testSecret, true},
		{"paystack wrong secret", ProviderPaystack, body, signSHA512(body, "other"), testSecret, false},
		{"paystack tampered body", ProviderPaystack, tampered, paystackValid, testSecret, false},
		{"paystack missing header", ProviderPaystack, body, "", testSecret, false},
		{"paystack malformed hex", ProviderPaystack, body, "zzzz", testSecret, false},
		{"paystack truncated", ProviderPaystack, body, paystackValid[:len(paystackValid)-2], testSecret, false},
		{"paystack empty secret", ProviderPaystack, body, signSHA512(body, ""), "", false},

		{"stripe valid", ProviderStripe, body, stripeValid, testSecret, true},
		{"stripe sha256= prefix", ProviderStripe, body, "sha256=" + stripeValid, testSecret, true},
		{"stripe SHA256= prefix case-insensitive", ProviderStripe, body, "SHA256=" + stripeValid, testSecret, true},
		{"stripe wrong secret", ProviderStripe, body, signSHA256(body, "other"), testSecret, false},
		{"stripe tampered body", ProviderStripe, tampered, stripeValid, testSecret, false},
		{"stripe paystack signature rejected", ProviderStripe, body, paystackValid, testSecret, false},
		{"paystack stripe signature rejected", ProviderPaystack, body, stripeValid, testSecret, false},
		{"stripe empty after prefix", ProviderStripe, body, "sha256=", testSecret, false},
		{"stripe missing header", ProviderStripe, body, "", testSecret, false},

		{"unknown provider", Provider("paypal"), body, paystackValid, testSecret, false},
		{"empty provider", Provider(""), body, paystackValid, testSecret, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := VerifySignature(tc.provider, tc.body, tc.header, tc.secret); got != tc.wantValid {
				t.Fatalf("VerifySignature() = %v, want %v", got, tc.wantValid)
			}
		})
	}
}

func TestPayloadHash(t *testing.T) {
	// Known SHA-256 vector.
	if got, want := PayloadHash([]byte("hello")), "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"; got != want {
		t.Fatalf("PayloadHash(hello) = %s, want %s", got, want)
	}
	// Whitespace matters: the hash is over the exact raw bytes.
	if PayloadHash([]byte(`{"a":1}`)) == PayloadHash([]byte(`{"a": 1}`)) {
		t.Fatal("expected different hashes for different raw bytes")
	}
	if got := PayloadHash(nil); len(got) != 64 {
		t.Fatalf("PayloadHash(nil) length = %d, want 64", len(got))
	}
}
