package cfg

import (
	"reflect"
	"strings"
	"testing"
)

func TestParseAPIConfigCORS(t *testing.T) {
	input := `
cors:
  allowedHeaders:
    - Content-Type
    - Authorization
  allowedMethods:
    - GET
    - POST
    - OPTIONS
  allowedOrigins:
    - https://grafana.example.com
  exposedHeaders:
    - X-Request-Id
  maxAge: 600
  optionStatusCode: 204
  ignoreOptions: true
  allowCredentials: true
`
	got, err := ParseAPIConfig(strings.NewReader(input))
	if err != nil {
		t.Fatalf("ParseAPIConfig failed: %v", err)
	}

	want := CORSConfig{
		AllowedHeaders:   []string{"Content-Type", "Authorization"},
		AllowedMethods:   []string{"GET", "POST", "OPTIONS"},
		AllowedOrigins:   []string{"https://grafana.example.com"},
		ExposedHeaders:   []string{"X-Request-Id"},
		MaxAge:           600,
		OptionStatusCode: 204,
		IgnoreOptions:    true,
		AllowCredentials: true,
	}

	if !reflect.DeepEqual(got.CORS, want) {
		t.Fatalf("CORS config mismatch:\ngot:  %+v\nwant: %+v", got.CORS, want)
	}
}
