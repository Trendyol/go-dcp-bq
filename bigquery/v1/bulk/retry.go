package bulk

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"strings"
	"time"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/googleapi"
)

const (
	errClassRateLimit   = "rate_limit"
	errClassTimeout     = "timeout"
	errClassUnavailable = "unavailable"
	errClassConflict    = "conflict"
	errClassInvalid     = "invalid"
	errClassAuth        = "auth"
	errClassOther       = "other"
)

func isDMLConflictMessage(msg string) bool {
	lower := strings.ToLower(msg)
	return strings.Contains(lower, "could not serialize access") ||
		strings.Contains(lower, "concurrent update") ||
		strings.Contains(lower, "aborted due to concurrent")
}

// isSingleTableMergeSourceError reports whether the BigQuery endpoint rejected a subquery
// MERGE source (for example, bigquery-emulator requires a single-table MERGE source).
func isSingleTableMergeSourceError(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "single-table reference") ||
		strings.Contains(lower, "source must be a single-table")
}

func isUnambiguousPreExecBigQueryError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var pme bigquery.PutMultiError
	if errors.As(err, &pme) {
		return false
	}
	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) {
		if apiErr.Code == http.StatusTooManyRequests {
			return true
		}
		if (apiErr.Code == http.StatusBadRequest || apiErr.Code == http.StatusConflict) &&
			isDMLConflictMessage(apiErr.Message) {
			return true
		}
		for _, item := range apiErr.Errors {
			switch item.Reason {
			case "rateLimitExceeded", "quotaExceeded":
				return true
			}
		}
		return false
	}
	if isDMLConflictMessage(err.Error()) {
		return true
	}
	return false
}

func isRetryableBigQueryError(err error, idempotent bool) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var pme bigquery.PutMultiError
	if errors.As(err, &pme) {
		return false
	}
	if isUnambiguousPreExecBigQueryError(err) {
		return true
	}
	if !idempotent {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) {
		switch apiErr.Code {
		case http.StatusRequestTimeout,
			http.StatusInternalServerError,
			http.StatusBadGateway,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout:
			return true
		}
		for _, item := range apiErr.Errors {
			switch item.Reason {
			case "backendError", "internalError", "timeout":
				return true
			}
		}
	}
	return false
}

func classifyBigQueryError(err error) string {
	if err == nil {
		return ""
	}
	var pme bigquery.PutMultiError
	if errors.As(err, &pme) {
		return errClassInvalid
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errClassTimeout
	}
	if cls := classifyGoogleAPIError(err); cls != "" {
		return cls
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return errClassTimeout
		}
		return errClassUnavailable
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return errClassUnavailable
	}
	return classifyBigQueryErrorMessage(err.Error())
}

func classifyGoogleAPIError(err error) string {
	var apiErr *googleapi.Error
	if !errors.As(err, &apiErr) {
		return ""
	}
	if isDMLConflictMessage(apiErr.Message) {
		return errClassConflict
	}
	switch apiErr.Code {
	case http.StatusTooManyRequests:
		return errClassRateLimit
	case http.StatusUnauthorized, http.StatusForbidden:
		return errClassAuth
	case http.StatusBadRequest, http.StatusNotFound:
		return errClassInvalid
	case http.StatusConflict:
		return errClassConflict
	case http.StatusRequestTimeout, http.StatusGatewayTimeout:
		return errClassTimeout
	case http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable:
		return errClassUnavailable
	default:
		return ""
	}
}

func classifyBigQueryErrorMessage(raw string) string {
	if isDMLConflictMessage(raw) {
		return errClassConflict
	}
	msg := strings.ToLower(raw)
	switch {
	case strings.Contains(msg, "rate limit") || strings.Contains(msg, "quota"):
		return errClassRateLimit
	case strings.Contains(msg, "unauthorized") || strings.Contains(msg, "permission") || strings.Contains(msg, "credential"):
		return errClassAuth
	case strings.Contains(msg, "invalid") || strings.Contains(msg, "schema") || strings.Contains(msg, "not found"):
		return errClassInvalid
	case strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline"):
		return errClassTimeout
	default:
		return errClassOther
	}
}

func jitteredBackoff(base time.Duration) time.Duration {
	if base <= time.Millisecond {
		return base
	}
	span := base / 5
	if span <= 0 {
		return base
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(span*2)+1))
	if err != nil {
		return base
	}
	return (base - span) + time.Duration(n.Int64())
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
