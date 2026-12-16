package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	rateLimitMaxRetries   = 4
	rateLimitPeekBytes    = 64 << 10
	rateLimitFallbackWait = 60 * time.Second
	rateLimitMaxBaseWait  = time.Hour
	rateLimitMaxJitter    = 60 * time.Second
	secondaryRateLimit    = "secondary rate limit"
)

// clock, sleep and jitter are package vars so tests can replace real time with a fake one.
var (
	clock = time.Now
	sleep = func(ctx context.Context, d time.Duration) error {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
	jitter = func() time.Duration {
		return rand.N(rateLimitMaxJitter)
	}
)

// rateLimitTransport waits out a GitHub rate limit refusal and resends the request. It reads every input from the
// refused response and never calls the rate_limit endpoint. It sits innermost in the transport chain, below the
// go-gh response cache, so a resend reaches the server rather than a cached refusal.
type rateLimitTransport struct {
	rt  http.RoundTripper
	log io.Writer
}

func newRateLimitTransport(rt http.RoundTripper, log io.Writer) http.RoundTripper {
	return &rateLimitTransport{rt: rt, log: log}
}

func (t *rateLimitTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	replayable := req.Body == nil || req.Body == http.NoBody || req.GetBody != nil
	fallbackWaits := 0
	send := req

	for retry := 1; ; retry++ {
		res, err := t.rt.RoundTrip(send)
		if err != nil {
			return nil, err
		}

		if !replayable || retry > rateLimitMaxRetries || !isRateLimited(res) {
			return res, nil
		}

		base, usedFallback := rateLimitBaseWait(res, fallbackWaits)
		if usedFallback {
			fallbackWaits++
		}
		wait := base + jitter()
		now := clock()
		wake := now.Add(wait)
		if deadline, ok := ctx.Deadline(); ok && deadline.Before(wake) {
			return res, nil
		}

		res.Body.Close()

		if t.log != nil {
			fmt.Fprintf(t.log, "gh: rate limited by %s; retry %d of %d at %s (in %s)\n",
				getHostname(req), retry, rateLimitMaxRetries, wake.UTC().Format(time.RFC3339), wait.Round(time.Second))
		}

		if err := sleep(ctx, wait); err != nil {
			return nil, err
		}

		send, err = cloneForResend(req)
		if err != nil {
			return nil, err
		}
	}
}

func cloneForResend(req *http.Request) (*http.Request, error) {
	clone := req.Clone(req.Context())
	if req.GetBody == nil {
		return clone, nil
	}
	body, err := req.GetBody()
	if err != nil {
		return nil, err
	}
	clone.Body = body
	return clone, nil
}

// isRateLimited reports whether res is a GitHub rate limit refusal. When it inspects the body, it puts the peeked
// bytes back in front of the unread rest, so the caller reads exactly what the server sent. A body that fails to read
// never counts as a refusal, so the caller sees the response and its read error.
func isRateLimited(res *http.Response) bool {
	if res.StatusCode == http.StatusTooManyRequests {
		return true
	}

	hasLimitHeader := res.Header.Get("Retry-After") != "" || res.Header.Get("X-Ratelimit-Remaining") == "0"

	switch res.StatusCode {
	case http.StatusForbidden:
		if hasLimitHeader {
			return true
		}
		peek, ok := peekBody(res)
		return ok && strings.Contains(strings.ToLower(string(peek)), secondaryRateLimit)
	case http.StatusOK:
		if !hasLimitHeader {
			return false
		}
		peek, ok := peekBody(res)
		return ok && hasGraphQLRateLimitError(peek)
	}
	return false
}

func hasGraphQLRateLimitError(body []byte) bool {
	var payload struct {
		Errors []struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"errors"`
	}
	if json.Unmarshal(body, &payload) != nil {
		return false
	}
	for _, e := range payload.Errors {
		if e.Type == "RATE_LIMITED" || strings.Contains(strings.ToLower(e.Message), secondaryRateLimit) {
			return true
		}
	}
	return false
}

// peekBody returns up to the first 64 KiB of the body, and false when reading it failed. A read error is replayed to
// the caller after the peeked bytes, so a truncated body fails where it would have failed without the peek.
func peekBody(res *http.Response) ([]byte, bool) {
	peek, err := io.ReadAll(io.LimitReader(res.Body, rateLimitPeekBytes))
	var rest io.Reader = res.Body
	if err != nil {
		rest = errReader{err: err}
	}
	res.Body = peekedBody{
		Reader: io.MultiReader(bytes.NewReader(peek), rest),
		Closer: res.Body,
	}
	return peek, err == nil
}

type errReader struct {
	err error
}

func (r errReader) Read([]byte) (int, error) {
	return 0, r.err
}

type peekedBody struct {
	io.Reader
	io.Closer
}

// rateLimitBaseWait returns the wait before jitter, and whether it is the doubling fallback wait.
func rateLimitBaseWait(res *http.Response, fallbackWaits int) (time.Duration, bool) {
	if seconds, err := strconv.ParseInt(res.Header.Get("Retry-After"), 10, 64); err == nil && seconds >= 0 {
		if seconds > int64(rateLimitMaxBaseWait/time.Second) {
			return rateLimitMaxBaseWait, false
		}
		return time.Duration(seconds) * time.Second, false
	}
	if res.Header.Get("X-Ratelimit-Remaining") == "0" {
		if reset, err := strconv.ParseInt(res.Header.Get("X-Ratelimit-Reset"), 10, 64); err == nil {
			return clampBaseWait(max(time.Unix(reset, 0).Sub(clock()), 0)), false
		}
	}
	return clampBaseWait(rateLimitFallbackWait << fallbackWaits), true
}

func clampBaseWait(d time.Duration) time.Duration {
	return min(d, rateLimitMaxBaseWait)
}
