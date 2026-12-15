package cfworker

import "testing"

func TestR2Throttled(t *testing.T) {
	for msg, want := range map[string]bool{
		"Error: put: Reduce your concurrent request rate for the same object. (10058)":        true,
		"Error: get: We encountered an internal error. Please try again. (10001)":             true,
		"Error: head: Service unavailable. (10043) ":                                          true,
		"Error: put: Your metadata headers exceed the maximum allowed metadata size. (10012)": false,
		"Error: network connection lost":                                                      false,
		"Error: put: the code (10058) is not at the end":                                      false,
	} {
		if got := r2Throttled(msg); got != want {
			t.Errorf("%q: %v, want %v", msg, got, want)
		}
	}
}
