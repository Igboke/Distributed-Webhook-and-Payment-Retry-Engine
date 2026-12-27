package httpapi

import (
	_ "embed"
	"net/http"
)

// openapiSpec is embedded so the binary is self-contained and the published contract can
// never drift from what the service ships.
//
//go:embed openapi.yaml
var openapiSpec []byte

func (h *Handler) openapiSpec(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(openapiSpec)
}
