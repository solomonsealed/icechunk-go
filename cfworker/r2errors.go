package cfworker

import "strings"

// r2RetryCodes are the R2 error codes that ask for a request to be tried
// again later: an internal error (10001, HTTP 500), an unavailable service
// (10043, 503), and too many requests (10058, 429), which R2 answers to more
// than one write a second to a key.
var r2RetryCodes = []string{"(10001)", "(10043)", "(10058)"}

// r2Throttled reports whether the message of an error an R2 binding threw
// asks for the call to be made again later. The binding ends the message
// with R2's error code in parentheses, as in "put: Reduce your concurrent
// request rate for the same object. (10058)".
func r2Throttled(msg string) bool {
	msg = strings.TrimSpace(msg)
	for _, code := range r2RetryCodes {
		if strings.HasSuffix(msg, code) {
			return true
		}
	}
	return false
}
