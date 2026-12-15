package goidempotencykeys

import "errors"

const (
	// CodeInvalidConfig is returned by New for an unusable Config.
	CodeInvalidConfig = "invalid_config"

	// CodeMissingKey is the code of the 400 response when RequireKey is set and the header is absent.
	CodeMissingKey = "missing_key"

	// CodeInvalidKey is the code of the 400 response for a malformed or duplicated key header.
	CodeInvalidKey = "invalid_key"

	// CodeBodyTooLarge is the code of the 413 response when the request body exceeds MaxBodyBytes.
	CodeBodyTooLarge = "body_too_large"

	// CodeInvalidBody is the code of the 400 response when the request body cannot be read.
	CodeInvalidBody = "invalid_body"

	// CodeKeyMismatch is the code of the 422 response when a key is reused with a different request.
	CodeKeyMismatch = "key_reused_with_different_request"

	// CodeInFlight is the code of the 409 response while the first request is still running.
	CodeInFlight = "request_in_flight"

	// CodeStore is the code of a failed or unexpected Redis operation.
	CodeStore = "store_error"

	// CodeLockLost is the code reported when the lock expired before the response could be stored.
	CodeLockLost = "lock_lost"

	// CodeCorruptRecord is the code reported when a stored response cannot be decoded.
	CodeCorruptRecord = "corrupt_record"

	// CodeCanceled is the code of the 503 response when the caller gave up while waiting.
	CodeCanceled = "request_canceled"

	// CodeInternal is the code reported for an internal failure such as a failing random source.
	CodeInternal = "internal_error"
)

// Error is the single error type of the library. Code is stable and machine readable.
// Messages are fixed strings and never contain request data, keys or bodies.
type Error struct {
	// Code is one of the Code constants.
	Code string

	// Message is a short fixed description.
	Message string

	// Err is the underlying cause, if any.
	Err error
}

// Error implements the error interface.
func (e *Error) Error() string {
	return "goidempotencykeys: " + e.Code + ": " + e.Message
}

// Unwrap returns the underlying cause so errors.Is and errors.As see through the Error.
func (e *Error) Unwrap() error {
	return e.Err
}

// ErrorCode returns the Code of the first *Error in the chain of err, or "" when there is none.
func ErrorCode(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

func newError(code, message string, cause error) *Error {
	return &Error{Code: code, Message: message, Err: cause}
}
