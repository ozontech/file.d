package http_request

import (
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/ozontech/file.d/cfg"
	"github.com/ozontech/file.d/pipeline"
	"github.com/ozontech/file.d/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------- Do method integration tests ----------

func TestDo_SuccessfulRequest(t *testing.T) {
	var mu sync.Mutex
	method := ""

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		method = r.Method
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"result":"ok"}`))
	})

	server, addr := startTestServer(handler)
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	p := makeTestPlugin(t, &Config{
		Address:       addr,
		Method:        "POST",
		ContentType:   "application/json",
		ResponseField: "response",
		SuccessCodes:  []int{200},
		Timeout:       cfg.Duration("5s"),
		Retention:     cfg.Duration("10ms"),
	})

	event := makeEvent(t, `{"foo":"bar"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)

	mu.Lock()
	assert.Equal(t, "POST", method)
	mu.Unlock()

	assert.Equal(t, `{"result":"ok"}`, event.Root.Dig("response").AsString())
}

func TestDo_NonSuccessStatusCode(t *testing.T) {
	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{}`))
	}))
	require.NoError(t, waitForServer(addr))
	defer server.Close()
	time.Sleep(50 * time.Millisecond)

	p := makeTestPlugin(t, &Config{
		Address:      addr,
		Method:       "POST",
		ContentType:  "application/json",
		SuccessCodes: []int{200},
		Retry:        1,
	})

	event := makeEvent(t, `{"foo":"bar"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)
}

func TestDo_RequestCreationErrorIsNotRetried(t *testing.T) {
	p := makeTestPlugin(t, &Config{
		Address:      "http://example.com",
		Method:       "GET",
		ContentType:  "application/json",
		SuccessCodes: []int{200},
		Timeout:      cfg.Duration("1s"),
		Retention:    cfg.Duration("1ms"),
	})

	p.config.Method = "BAD METHOD"
	b := &countingBackOff{}
	p.backoffStrategy = b

	event := makeEvent(t, `{}`)
	result := p.Do(event)

	assert.Equal(t, pipeline.ActionPass, result)
	assert.Zero(t, b.nextCalls, "request creation errors must not be retried")
}

func TestDo_WithURLParams(t *testing.T) {
	var mu sync.Mutex
	requestURI := ""

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestURI = r.RequestURI
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`ok`))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	p := makeTestPlugin(t, &Config{
		Address:      addr + "/{{ .id }}/profile",
		Method:       "POST",
		ContentType:  "application/json",
		Params:       map[string]string{"id": "user_id"},
		SuccessCodes: []int{200},
		Timeout:      cfg.Duration("5s"),
		Retention:    cfg.Duration("10ms"),
	})

	event := makeEvent(t, `{"user_id":"123"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)

	mu.Lock()
	assert.Contains(t, requestURI, "/123/profile")
	mu.Unlock()
}

func TestDo_URLTemplateEscaping(t *testing.T) {
	var mu sync.Mutex
	requestURI := ""

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestURI = r.RequestURI
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`ok`))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	p := makeTestPlugin(t, &Config{
		Address:      addr + "/api/{{ .id }}",
		Method:       "GET",
		ContentType:  "application/json",
		Params:       map[string]string{"id": "user_id"},
		SuccessCodes: []int{200},
		Timeout:      cfg.Duration("5s"),
		Retention:    cfg.Duration("10ms"),
	})

	event := makeEvent(t, `{"user_id":"a/b?c&d=e #f"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)

	mu.Lock()
	assert.Contains(t, requestURI, "/api/a%2Fb%3Fc%26d%3De%20%23f")
	assert.NotContains(t, requestURI, "a/b?c")
	mu.Unlock()
}

func TestDo_URLTemplateDefaultEscaping(t *testing.T) {
	var mu sync.Mutex
	requestURI := ""

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestURI = r.RequestURI
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`ok`))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	p := makeTestPlugin(t, &Config{
		Address:      addr + "/api/{{ .id | default \"a/b c\" }}",
		Method:       "GET",
		ContentType:  "application/json",
		Params:       map[string]string{"id": "missing_id"},
		SuccessCodes: []int{200},
		Timeout:      cfg.Duration("5s"),
		Retention:    cfg.Duration("10ms"),
	})

	event := makeEvent(t, `{}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)

	mu.Lock()
	assert.Contains(t, requestURI, "/api/a%2Fb%20c")
	mu.Unlock()
}

func TestDo_WithQueryParams(t *testing.T) {
	var mu sync.Mutex
	requestURI := ""

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestURI = r.RequestURI
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`ok`))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	p := makeTestPlugin(t, &Config{
		Address:      addr + "/search",
		Method:       "GET",
		ContentType:  "application/json",
		Params:       map[string]string{"q": "query", "limit": "max_results"},
		SuccessCodes: []int{200},
		Timeout:      cfg.Duration("5s"),
		Retention:    cfg.Duration("10ms"),
	})

	event := makeEvent(t, `{"query":"hello","max_results":"10"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)

	mu.Lock()
	assert.Contains(t, requestURI, "q=hello")
	assert.Contains(t, requestURI, "limit=10")
	mu.Unlock()
}

func TestDo_MixedParams_URLAndQuery(t *testing.T) {
	var mu sync.Mutex
	requestURI := ""

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestURI = r.RequestURI
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`ok`))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	p := makeTestPlugin(t, &Config{
		Address:      addr + "/{{ .tenant }}/items",
		Method:       "GET",
		ContentType:  "application/json",
		Params:       map[string]string{"tenant": "tenant_name", "filter": "filter_by"},
		SuccessCodes: []int{200},
		Timeout:      cfg.Duration("5s"),
		Retention:    cfg.Duration("10ms"),
	})

	event := makeEvent(t, `{"tenant_name":"acme","filter_by":"active"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)

	mu.Lock()
	assert.Contains(t, requestURI, "/acme/items")
	assert.Contains(t, requestURI, "filter=active")
	mu.Unlock()
}

func TestDo_CustomHeaders(t *testing.T) {
	var mu sync.Mutex
	receivedHeaders := make(http.Header)

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		receivedHeaders = r.Header.Clone()
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`ok`))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	p := makeTestPlugin(t, &Config{
		Address:      addr,
		Method:       "POST",
		ContentType:  "application/json",
		Headers:      map[string]string{"X-Custom-Header": "custom_value", "Authorization": "Bearer token123"},
		SuccessCodes: []int{200},
		Timeout:      cfg.Duration("5s"),
		Retention:    cfg.Duration("10ms"),
	})

	event := makeEvent(t, `{"foo":"bar"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)

	mu.Lock()
	assert.Equal(t, "custom_value", receivedHeaders.Get("X-Custom-Header"))
	assert.Equal(t, "Bearer token123", receivedHeaders.Get("Authorization"))
	mu.Unlock()
}

func TestDo_WithEventThroughPipelineMock(t *testing.T) {
	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	config := test.NewConfig(&Config{
		Address:       addr,
		Method:        "POST",
		ContentType:   "application/json",
		ResponseField: "http_response",
		SuccessCodes:  []int{200},
		Timeout:       cfg.Duration("5s"),
		Retention:     cfg.Duration("10ms"),
	}, nil)

	p, input, output := test.NewPipelineMock(
		test.NewActionPluginStaticInfo(factory, config, pipeline.MatchModeAnd, nil, false),
	)

	wg := &sync.WaitGroup{}
	wg.Add(1)

	output.SetOutFn(func(e *pipeline.Event) {
		assert.Equal(t, `{"status":"ok"}`, e.Root.Dig("http_response").AsString())
		wg.Done()
	})

	input.In(0, "test", test.NewOffset(0), []byte(`{"message":"hello"}`))

	wg.Wait()
	p.Stop()
}

func TestDo_ServerTimeout(t *testing.T) {
	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(5 * time.Second)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`ok`))
	}))
	require.NoError(t, waitForServer(addr))
	defer server.Close()
	time.Sleep(50 * time.Millisecond)

	p := makeTestPlugin(t, &Config{
		Address:      addr,
		Method:       "POST",
		ContentType:  "application/json",
		SuccessCodes: []int{200},
		Retry:        1,
		Timeout:      cfg.Duration("1s"),
		Retention:    cfg.Duration("1ms"),
	})

	event := makeEvent(t, `{"foo":"bar"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)
}

func TestDo_NoResponseField(t *testing.T) {
	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`created`))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	p := makeTestPlugin(t, &Config{
		Address:      addr,
		Method:       "POST",
		ContentType:  "application/json",
		SuccessCodes: []int{201},
		Timeout:      cfg.Duration("5s"),
		Retention:    cfg.Duration("10ms"),
		// ResponseField is empty — no response stored
	})

	event := makeEvent(t, `{"a":1}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)

	// The original event should remain unchanged
	assert.Equal(t, `{"a":1}`, event.Root.EncodeToString())
}

func TestDo_ResponseBodyTooLarge(t *testing.T) {
	var mu sync.Mutex
	requests := 0

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("too large"))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	mu.Lock()
	requests = 0
	mu.Unlock()

	p := makeTestPlugin(t, &Config{
		Address:             addr,
		Method:              "GET",
		ContentType:         "application/json",
		ResponseField:       "response",
		SuccessCodes:        []int{200},
		Timeout:             cfg.Duration("5s"),
		Retention:           cfg.Duration("1ms"),
		Retry:               3,
		MaxResponseBodySize: "1 B",
	})

	event := makeEvent(t, `{"foo":"bar"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)
	assert.Nil(t, event.Root.Dig("response"))

	mu.Lock()
	assert.Equal(t, 1, requests, "oversized response must not be retried")
	mu.Unlock()
}

func TestDo_ResponseBodyTooLargeTruncate(t *testing.T) {
	var mu sync.Mutex
	requests := 0

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("too large"))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	mu.Lock()
	requests = 0
	mu.Unlock()

	p := makeTestPlugin(t, &Config{
		Address:                   addr,
		Method:                    "GET",
		ContentType:               "application/json",
		ResponseField:             "response",
		SuccessCodes:              []int{200},
		Timeout:                   cfg.Duration("5s"),
		Retention:                 cfg.Duration("1ms"),
		Retry:                     3,
		MaxResponseBodySize:       "1 B",
		MaxResponseBodySizeAction: maxResponseBodySizeActionTruncate,
	})

	event := makeEvent(t, `{"foo":"bar"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)
	assert.Equal(t, "t", event.Root.Dig("response").AsString())

	mu.Lock()
	assert.Equal(t, 1, requests, "oversized response must not be retried")
	mu.Unlock()
}

func TestDo_ResponseBodyTooLargeSkip(t *testing.T) {
	var mu sync.Mutex
	requests := 0

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("too large"))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	mu.Lock()
	requests = 0
	mu.Unlock()

	p := makeTestPlugin(t, &Config{
		Address:                   addr,
		Method:                    "GET",
		ContentType:               "application/json",
		ResponseField:             "response",
		SuccessCodes:              []int{200},
		Timeout:                   cfg.Duration("5s"),
		Retention:                 cfg.Duration("1ms"),
		Retry:                     3,
		MaxResponseBodySize:       "1 B",
		MaxResponseBodySizeAction: maxResponseBodySizeActionSkip,
	})

	event := makeEvent(t, `{"foo":"bar"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)
	assert.Nil(t, event.Root.Dig("response"))

	mu.Lock()
	assert.Equal(t, 1, requests, "oversized response must not be retried")
	mu.Unlock()
}

func TestDo_NonSuccessStatusCodeOversizedBodyIsNotRetried(t *testing.T) {
	tests := []struct {
		name   string
		action string
	}{
		{
			name:   maxResponseBodySizeActionFail,
			action: maxResponseBodySizeActionFail,
		},
		{
			name:   maxResponseBodySizeActionTruncate,
			action: maxResponseBodySizeActionTruncate,
		},
		{
			name:   maxResponseBodySizeActionSkip,
			action: maxResponseBodySizeActionSkip,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			requests := 0

			server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				requests++
				mu.Unlock()
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("too large"))
			}))
			defer server.Close()
			require.NoError(t, waitForServer(addr))

			mu.Lock()
			requests = 0
			mu.Unlock()

			p := makeTestPlugin(t, &Config{
				Address:                   addr,
				Method:                    "GET",
				ContentType:               "application/json",
				SuccessCodes:              []int{200},
				Timeout:                   cfg.Duration("5s"),
				Retention:                 cfg.Duration("1ms"),
				Retry:                     3,
				MaxResponseBodySize:       "1 B",
				MaxResponseBodySizeAction: tt.action,
			})

			event := makeEvent(t, `{"foo":"bar"}`)
			result := p.Do(event)
			assert.Equal(t, pipeline.ActionPass, result)

			mu.Lock()
			assert.Equal(t, 1, requests, "oversized non-success response must not be retried")
			mu.Unlock()
		})
	}
}

func TestDo_MultipleSuccessCodes(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
	}{
		{"200 OK", http.StatusOK},
		{"201 Created", http.StatusCreated},
		{"204 No Content", http.StatusNoContent},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.statusCode)
				_, _ = w.Write([]byte(`ok`))
			}))
			defer server.Close()
			require.NoError(t, waitForServer(addr))

			p := makeTestPlugin(t, &Config{
				Address:      addr,
				Method:       "GET",
				ContentType:  "application/json",
				SuccessCodes: []int{200, 201, 204},
				Timeout:      cfg.Duration("5s"),
				Retention:    cfg.Duration("10ms"),
			})

			event := makeEvent(t, `{"x":"y"}`)
			result := p.Do(event)
			assert.Equal(t, pipeline.ActionPass, result)
		})
	}
}

func TestDo_GETMethod(t *testing.T) {
	var mu sync.Mutex
	method := ""

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		method = r.Method
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`ok`))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	p := makeTestPlugin(t, &Config{
		Address:      addr,
		Method:       "GET",
		ContentType:  "application/json",
		SuccessCodes: []int{200},
		Timeout:      cfg.Duration("5s"),
		Retention:    cfg.Duration("10ms"),
	})

	event := makeEvent(t, `{"a":1}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)

	mu.Lock()
	assert.Equal(t, "GET", method)
	mu.Unlock()
}

func TestDo_EmptyParamUsesDefault(t *testing.T) {
	// When a param used in the address template is empty/missing, its default is used.
	var mu sync.Mutex
	requestURI := ""

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestURI = r.RequestURI
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`ok`))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	p := makeTestPlugin(t, &Config{
		Address:      addr + "/{{ .id | default \"missing\" }}",
		Method:       "POST",
		ContentType:  "application/json",
		Params:       map[string]string{"id": "nonexistent_field", "extra": "extra_field"},
		SuccessCodes: []int{200},
		Timeout:      cfg.Duration("5s"),
		Retention:    cfg.Duration("10ms"),
	})

	event := makeEvent(t, `{"extra_field":"hello"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionPass, result)

	mu.Lock()
	assert.Contains(t, requestURI, "/missing")
	assert.Contains(t, requestURI, "extra=hello")
	mu.Unlock()
}

func TestDo_MissingRequiredParamWithoutDefaultDiscards(t *testing.T) {
	var mu sync.Mutex
	requests := 0

	server, addr := startTestServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/{{ .id }}" {
			mu.Lock()
			requests++
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`ok`))
	}))
	defer server.Close()
	require.NoError(t, waitForServer(addr))

	p := makeTestPlugin(t, &Config{
		Address:      addr + "/{{ .id }}",
		Method:       "GET",
		ContentType:  "application/json",
		Params:       map[string]string{"id": "field.id"},
		SuccessCodes: []int{200},
		Timeout:      cfg.Duration("5s"),
		Retention:    cfg.Duration("10ms"),
	})

	event := makeEvent(t, `{"other": "value"}`)
	result := p.Do(event)
	assert.Equal(t, pipeline.ActionDiscard, result)

	mu.Lock()
	assert.Equal(t, 0, requests, "no HTTP request must be sent for a discarded event")
	mu.Unlock()
}
