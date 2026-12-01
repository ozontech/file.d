package http_request

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetRequiredParams(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		address  string
		expected map[string]struct{}
	}{
		{
			name:     "no params",
			address:  "http://example.com/api",
			expected: map[string]struct{}{},
		},
		{
			name:     "single required param",
			address:  "http://example.com/api/{{ .id }}",
			expected: map[string]struct{}{"id": {}},
		},
		{
			name:     "param with default - not required",
			address:  "http://example.com/api/{{ .id | default \"unknown\" }}",
			expected: map[string]struct{}{},
		},
		{
			name:     "multiple params with default",
			address:  "http://example.com/{{ .tenant | default \"default\" }}/{{ .user | default \"guest\" }}",
			expected: map[string]struct{}{},
		},
		{
			name:     "mixed required and optional",
			address:  "http://example.com/api/{{ .id }}/items?filter={{ .filter | default \"all\" }}",
			expected: map[string]struct{}{"id": {}},
		},
		{
			name:     "multiple required params",
			address:  "http://example.com/{{ .tenant }}/{{ .user }}/profile",
			expected: map[string]struct{}{"tenant": {}, "user": {}},
		},
		{
			name:     "path with required",
			address:  "http://example.com/{{ .id }}/profile",
			expected: map[string]struct{}{"id": {}},
		},
		{
			name:     "other filter is still required",
			address:  `http://example.com/{{ .id | printf "%s" }}`,
			expected: map[string]struct{}{"id": {}},
		},
		{
			name:     "printf param is required",
			address:  `http://example.com/{{ printf "%s" .id }}`,
			expected: map[string]struct{}{"id": {}},
		},
		{
			name:     "param with default and other filter - not required",
			address:  `http://example.com/{{ .id | printf "%s" | default "unknown" }}`,
			expected: map[string]struct{}{},
		},
		{
			name:     "default as leading function - not required",
			address:  "http://example.com/{{ default \"unknown\" .id }}",
			expected: map[string]struct{}{},
		},
		{
			name:     "param in if condition is required",
			address:  "http://example.com/{{ if .id }}{{ .id }}{{ end }}",
			expected: map[string]struct{}{"id": {}},
		},
		{
			name:     "param used with and without default is required",
			address:  "http://example.com/{{ .id | default \"unknown\" }}/{{ .id }}",
			expected: map[string]struct{}{"id": {}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmpl, err := newAddressTemplate(tt.address)
			require.NoError(t, err)
			result := getRequiredParams(tmpl)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestNewAddressTemplateInvalid(t *testing.T) {
	t.Parallel()

	_, err := newAddressTemplate("http://example.com/{{ .id ")
	assert.Error(t, err)
}

func TestValidateRequiredParams(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		required    map[string]struct{}
		paramFields map[string][]string
		wantErr     bool
	}{
		{
			name:        "all required params are defined",
			required:    map[string]struct{}{"id": {}},
			paramFields: map[string][]string{"id": {"field.id"}},
		},
		{
			name:        "required param is missing",
			required:    map[string]struct{}{"id": {}},
			paramFields: map[string][]string{"other": {"field.other"}},
			wantErr:     true,
		},
		{
			name:        "no required params",
			required:    map[string]struct{}{},
			paramFields: map[string][]string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateRequiredParams(tt.required, tt.paramFields)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// ---------- test helpers ----------

// startTestServer starts an HTTP server on a random port and returns it
// together with the base URL (http://...). Caller must close the server.
