package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type scriptedResponse struct {
	status  int
	headers map[string]string
	body    string
}

type recordedRequest struct {
	method string
	path   string
	header http.Header
	body   string
}

type rateLimitServer struct {
	url      string
	mu       sync.Mutex
	requests []recordedRequest
}

func (s *rateLimitServer) received() []recordedRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recordedRequest(nil), s.requests...)
}

func newRateLimitServer(t *testing.T, responses ...scriptedResponse) *rateLimitServer {
	t.Helper()
	s := &rateLimitServer{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		s.mu.Lock()
		n := len(s.requests)
		s.requests = append(s.requests, recordedRequest{method: r.Method, path: r.URL.Path, header: r.Header.Clone(), body: string(body)})
		s.mu.Unlock()
		require.Less(t, n, len(responses), "unexpected request %d", n+1)
		res := responses[n]
		for k, v := range res.headers {
			w.Header().Set(k, v)
		}
		w.WriteHeader(res.status)
		_, _ = io.WriteString(w, res.body)
	}))
	t.Cleanup(ts.Close)
	t.Cleanup(func() {
		for _, r := range s.received() {
			assert.NotEqual(t, "/rate_limit", r.path)
		}
	})
	s.url = ts.URL
	return s
}

type fakeTime struct {
	now   time.Time
	waits []time.Duration
}

var fakeStart = time.Date(2027, 1, 15, 8, 0, 0, 0, time.UTC)

// useFakeTime swaps the clock and sleep for a fake that advances on each wait. A fixedJitter below zero keeps the
// real jitter source.
func useFakeTime(t *testing.T, fixedJitter time.Duration) *fakeTime {
	t.Helper()
	t.Setenv("GH_DEBUG", "")
	f := &fakeTime{now: fakeStart}
	origClock, origSleep, origJitter := clock, sleep, jitter
	t.Cleanup(func() { clock, sleep, jitter = origClock, origSleep, origJitter })
	clock = func() time.Time { return f.now }
	sleep = func(ctx context.Context, d time.Duration) error {
		f.waits = append(f.waits, d)
		f.now = f.now.Add(d)
		return nil
	}
	if fixedJitter >= 0 {
		jitter = func() time.Duration { return fixedJitter }
	}
	return f
}

func newRateLimitClient(t *testing.T, s *rateLimitServer, log io.Writer) *http.Client {
	t.Helper()
	client, err := NewHTTPClient(HTTPClientOptions{
		AppVersion: "v1.2.3",
		Config:     legacyConfig{serverHostname(t, s.url) + ":oauth_token": "MYTOKEN"},
		Log:        log,
	})
	require.NoError(t, err)
	return client
}

func doGet(t *testing.T, client *http.Client, url string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest("GET", url+"/repos/o/r", nil)
	require.NoError(t, err)
	res, err := client.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	return res, string(body)
}

func resetIn(d time.Duration) string {
	return strconv.FormatInt(fakeStart.Add(d).Unix(), 10)
}

const secondaryLimitBody = `{"message":"You have exceeded a Secondary Rate Limit. Please wait a few minutes before you try again."}`

func TestRateLimit429RetryAfter(t *testing.T) {
	f := useFakeTime(t, -1)
	s := newRateLimitServer(t,
		scriptedResponse{status: 429, headers: map[string]string{"Retry-After": "30"}, body: `{"message":"slow down"}`},
		scriptedResponse{status: 200, body: `{"ok":true}`},
	)

	res, body := doGet(t, newRateLimitClient(t, s, nil), s.url)

	assert.Equal(t, 200, res.StatusCode)
	assert.Equal(t, `{"ok":true}`, body)
	assert.Len(t, s.received(), 2)
	require.Len(t, f.waits, 1)
	assert.GreaterOrEqual(t, f.waits[0], 30*time.Second)
	assert.Less(t, f.waits[0], 90*time.Second)
}

func TestRateLimit403RemainingZeroWaitsForReset(t *testing.T) {
	f := useFakeTime(t, -1)
	s := newRateLimitServer(t,
		scriptedResponse{status: 403, headers: map[string]string{"X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": resetIn(600 * time.Second)}},
		scriptedResponse{status: 200, body: `{}`},
	)

	res, _ := doGet(t, newRateLimitClient(t, s, nil), s.url)

	assert.Equal(t, 200, res.StatusCode)
	require.Len(t, f.waits, 1)
	assert.GreaterOrEqual(t, f.waits[0], 600*time.Second)
	assert.Less(t, f.waits[0], 660*time.Second)
}

func TestRateLimitSecondaryLimitBodyDoublesAndGivesUp(t *testing.T) {
	f := useFakeTime(t, 5*time.Second)
	refused := scriptedResponse{status: 403, body: secondaryLimitBody}
	last := scriptedResponse{status: 403, body: `{"message":"secondary rate limit, attempt 5","padding":"` + strings.Repeat("abcdefghij", 10_000) + `"}`}
	s := newRateLimitServer(t, refused, refused, refused, refused, last)
	var log bytes.Buffer

	res, body := doGet(t, newRateLimitClient(t, s, &log), s.url)

	assert.Equal(t, 403, res.StatusCode)
	assert.Equal(t, last.body, body)
	assert.Len(t, s.received(), 5)
	assert.Equal(t, []time.Duration{65 * time.Second, 125 * time.Second, 245 * time.Second, 485 * time.Second}, f.waits)
	assert.Equal(t, strings.Join([]string{
		"gh: rate limited by 127.0.0.1; retry 1 of 4 at 2027-01-15T08:01:05Z (in 1m5s)",
		"gh: rate limited by 127.0.0.1; retry 2 of 4 at 2027-01-15T08:03:10Z (in 2m5s)",
		"gh: rate limited by 127.0.0.1; retry 3 of 4 at 2027-01-15T08:07:15Z (in 4m5s)",
		"gh: rate limited by 127.0.0.1; retry 4 of 4 at 2027-01-15T08:15:20Z (in 8m5s)",
		"",
	}, "\n"), log.String())
}

func TestRateLimitPermission403PassesThrough(t *testing.T) {
	f := useFakeTime(t, 5*time.Second)
	forbidden := `{"message":"Resource not accessible by integration"}`
	s := newRateLimitServer(t, scriptedResponse{status: 403, body: forbidden})

	res, body := doGet(t, newRateLimitClient(t, s, nil), s.url)

	assert.Equal(t, 403, res.StatusCode)
	assert.Equal(t, forbidden, body)
	assert.Len(t, s.received(), 1)
	assert.Empty(t, f.waits)
}

func TestRateLimitBodyLargerThanPeekIsByteIdentical(t *testing.T) {
	useFakeTime(t, 5*time.Second)
	large := `{"message":"` + strings.Repeat("abcdefghij", 10_000) + `"}`
	s := newRateLimitServer(t, scriptedResponse{status: 403, body: large})

	_, body := doGet(t, newRateLimitClient(t, s, nil), s.url)

	assert.Equal(t, large, body)
}

func TestRateLimitGraphQLRateLimited(t *testing.T) {
	f := useFakeTime(t, 5*time.Second)
	s := newRateLimitServer(t,
		scriptedResponse{
			status:  200,
			headers: map[string]string{"X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": resetIn(120 * time.Second)},
			body:    `{"errors":[{"type":"RATE_LIMITED","message":"API rate limit exceeded for user ID 1."}]}`,
		},
		scriptedResponse{status: 200, body: `{"data":{"viewer":{"login":"monalisa"}}}`},
	)

	res, body := doGet(t, newRateLimitClient(t, s, nil), s.url)

	assert.Equal(t, 200, res.StatusCode)
	assert.Equal(t, `{"data":{"viewer":{"login":"monalisa"}}}`, body)
	assert.Equal(t, []time.Duration{125 * time.Second}, f.waits)
}

func TestRateLimit200WithNormalBodyPassesThrough(t *testing.T) {
	f := useFakeTime(t, 5*time.Second)
	s := newRateLimitServer(t, scriptedResponse{
		status:  200,
		headers: map[string]string{"X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": resetIn(120 * time.Second)},
		body:    `{"data":{"viewer":{"login":"monalisa"}}}`,
	})

	_, body := doGet(t, newRateLimitClient(t, s, nil), s.url)

	assert.Equal(t, `{"data":{"viewer":{"login":"monalisa"}}}`, body)
	assert.Len(t, s.received(), 1)
	assert.Empty(t, f.waits)
}

func TestRateLimitBaseWait(t *testing.T) {
	tests := []struct {
		name     string
		headers  map[string]string
		wantWait time.Duration
	}{
		{
			name:     "Retry-After wins over reset",
			headers:  map[string]string{"Retry-After": "10", "X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": resetIn(600 * time.Second)},
			wantWait: 15 * time.Second,
		},
		{
			name:     "reset in the past waits for the jitter only",
			headers:  map[string]string{"X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": resetIn(-100 * time.Second)},
			wantWait: 5 * time.Second,
		},
		{
			name:     "Retry-After over one hour is clamped",
			headers:  map[string]string{"Retry-After": "7200"},
			wantWait: time.Hour + 5*time.Second,
		},
		{
			name:     "reset over one hour is clamped",
			headers:  map[string]string{"X-Ratelimit-Remaining": "0", "X-Ratelimit-Reset": resetIn(3 * time.Hour)},
			wantWait: time.Hour + 5*time.Second,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := useFakeTime(t, 5*time.Second)
			s := newRateLimitServer(t,
				scriptedResponse{status: 429, headers: tt.headers},
				scriptedResponse{status: 200},
			)

			res, _ := doGet(t, newRateLimitClient(t, s, nil), s.url)

			assert.Equal(t, 200, res.StatusCode)
			assert.Equal(t, []time.Duration{tt.wantWait}, f.waits)
		})
	}
}

func TestRateLimitUnreplayableBodyIsNotRetried(t *testing.T) {
	f := useFakeTime(t, 5*time.Second)
	s := newRateLimitServer(t, scriptedResponse{status: 429, headers: map[string]string{"Retry-After": "1"}, body: "refused"})
	client := newRateLimitClient(t, s, nil)

	req, err := http.NewRequest("POST", s.url+"/graphql", io.NopCloser(strings.NewReader(`{"query":"{}"}`)))
	require.NoError(t, err)
	require.Nil(t, req.GetBody)
	res, err := client.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	require.NoError(t, err)

	assert.Equal(t, 429, res.StatusCode)
	assert.Equal(t, "refused", string(body))
	assert.Len(t, s.received(), 1)
	assert.Empty(t, f.waits)
}

func TestRateLimitResendCarriesIdenticalBodyAndHeaders(t *testing.T) {
	useFakeTime(t, 5*time.Second)
	refused := scriptedResponse{status: 429, headers: map[string]string{"Retry-After": "1"}}
	s := newRateLimitServer(t, refused, refused, scriptedResponse{status: 200})
	client := newRateLimitClient(t, s, nil)

	req, err := http.NewRequest("POST", s.url+"/graphql", strings.NewReader(`{"query":"mutation{}"}`))
	require.NoError(t, err)
	res, err := client.Do(req)
	require.NoError(t, err)
	res.Body.Close()

	got := s.received()
	require.Len(t, got, 3)
	assert.Equal(t, "token MYTOKEN", got[0].header.Get("Authorization"))
	for _, r := range got {
		assert.Equal(t, "POST", r.method)
		assert.Equal(t, `{"query":"mutation{}"}`, r.body)
		assert.Equal(t, got[0].header, r.header)
	}
}

func TestRateLimitCancelDuringWait(t *testing.T) {
	useFakeTime(t, 5*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sleep = func(ctx context.Context, d time.Duration) error {
		cancel()
		return origSleepForTest(ctx, d)
	}
	s := newRateLimitServer(t, scriptedResponse{status: 429, headers: map[string]string{"Retry-After": "30"}})
	client := newRateLimitClient(t, s, nil)

	req, err := http.NewRequestWithContext(ctx, "GET", s.url+"/repos/o/r", nil)
	require.NoError(t, err)
	_, err = client.Do(req)

	assert.True(t, errors.Is(err, context.Canceled), "got %v", err)
	assert.Len(t, s.received(), 1)
}

// origSleepForTest is the production sleep, captured before any test swaps it.
var origSleepForTest = sleep

func TestRateLimitDeadlineBeforeWakeReturnsRefusal(t *testing.T) {
	f := useFakeTime(t, 5*time.Second)
	deadline := time.Now().Add(time.Hour)
	f.now = deadline.Add(-10 * time.Second)
	s := newRateLimitServer(t, scriptedResponse{status: 429, headers: map[string]string{"Retry-After": "30"}, body: "refused"})
	client := newRateLimitClient(t, s, nil)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", s.url+"/repos/o/r", nil)
	require.NoError(t, err)
	res, err := client.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	require.NoError(t, err)

	assert.Equal(t, 429, res.StatusCode)
	assert.Equal(t, "refused", string(body))
	assert.Empty(t, f.waits)
	assert.Len(t, s.received(), 1)
}

func TestRateLimitLogLineFormat(t *testing.T) {
	useFakeTime(t, 5*time.Second)
	s := newRateLimitServer(t,
		scriptedResponse{status: 429, headers: map[string]string{"Retry-After": "30"}},
		scriptedResponse{status: 200},
	)
	var log bytes.Buffer

	doGet(t, newRateLimitClient(t, s, &log), s.url)

	assert.Equal(t, fmt.Sprintf("gh: rate limited by 127.0.0.1; retry 1 of 4 at %s (in 35s)\n", fakeStart.Add(35*time.Second).Format(time.RFC3339)), log.String())
}

func TestRateLimitTruncatedBodyReturnsResponse(t *testing.T) {
	f := useFakeTime(t, 5*time.Second)
	s := newRateLimitServer(t, scriptedResponse{
		status:  403,
		headers: map[string]string{"Content-Length": "1000"},
		body:    `{"message":"You have exceeded a secondary rate limit`,
	})

	req, err := http.NewRequest("GET", s.url+"/repos/o/r", nil)
	require.NoError(t, err)
	res, err := newRateLimitClient(t, s, nil).Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)

	assert.Equal(t, 403, res.StatusCode)
	assert.Equal(t, `{"message":"You have exceeded a secondary rate limit`, string(body))
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Len(t, s.received(), 1)
	assert.Empty(t, f.waits)
}

func TestRateLimitUnreplayableRequestDoesNotReadStalledBody(t *testing.T) {
	useFakeTime(t, 5*time.Second)
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "{")
		w.(http.Flusher).Flush()
		<-release
	}))
	t.Cleanup(ts.Close)
	t.Cleanup(func() { close(release) })
	client := newRateLimitClient(t, &rateLimitServer{url: ts.URL}, nil)

	req, err := http.NewRequest("POST", ts.URL+"/graphql", io.NopCloser(strings.NewReader("{}")))
	require.NoError(t, err)
	done := make(chan *http.Response, 1)
	go func() {
		res, err := client.Do(req)
		assert.NoError(t, err)
		done <- res
	}()

	select {
	case res := <-done:
		require.NotNil(t, res)
		assert.Equal(t, 403, res.StatusCode)
		res.Body.Close()
	case <-time.After(5 * time.Second):
		t.Fatal("headers were not returned while the body stalled")
	}
}
