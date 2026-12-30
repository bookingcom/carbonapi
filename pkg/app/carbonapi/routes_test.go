package carbonapi

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bookingcom/carbonapi/pkg/cfg"
	"go.uber.org/zap"
)

func TestInitHandlersCORSConfig(t *testing.T) {
	t.Run("configured CORS options are applied", func(t *testing.T) {
		app := &App{
			config: cfg.API{
				CORS: cfg.CORSConfig{
					AllowedOrigins:   []string{"https://grafana.example.com"},
					AllowedMethods:   []string{"GET", "POST", "OPTIONS"},
					AllowedHeaders:   []string{"Content-Type", "X-Custom-Header"},
					ExposedHeaders:   []string{"X-Request-Id"},
					MaxAge:           600,
					OptionStatusCode: http.StatusNoContent,
					AllowCredentials: true,
				},
			},
		}

		h := initHandlers(app, zap.NewNop())

		req := httptest.NewRequest(http.MethodOptions, "/version", nil)
		req.Header.Set("Origin", "https://grafana.example.com")
		req.Header.Set("Access-Control-Request-Method", "POST")
		req.Header.Set("Access-Control-Request-Headers", "X-Custom-Header")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)

		if rr.Code != http.StatusNoContent {
			t.Fatalf("expected status %d, got %d", http.StatusNoContent, rr.Code)
		}
		if got := rr.Header().Get("Access-Control-Allow-Origin"); got != "https://grafana.example.com" {
			t.Fatalf("unexpected Access-Control-Allow-Origin: %q", got)
		}
		if got := rr.Header().Get("Access-Control-Allow-Credentials"); got != "true" {
			t.Fatalf("unexpected Access-Control-Allow-Credentials: %q", got)
		}
		if got := rr.Header().Get("Access-Control-Max-Age"); got != "600" {
			t.Fatalf("unexpected Access-Control-Max-Age: %q", got)
		}
	})

	t.Run("disallowed origin does not receive Allow-Origin header", func(t *testing.T) {
		app := &App{
			config: cfg.API{
				CORS: cfg.CORSConfig{
					AllowedOrigins: []string{"https://grafana.example.com"},
				},
			},
		}

		h := initHandlers(app, zap.NewNop())

		req := httptest.NewRequest(http.MethodGet, "/version", nil)
		req.Header.Set("Origin", "https://evil.example.com")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)

		if got := rr.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("expected empty Access-Control-Allow-Origin, got %q", got)
		}
	})
}
