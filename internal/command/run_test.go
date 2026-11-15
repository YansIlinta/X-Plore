package command

import (
	"bytes"
	"strings"
	"testing"
)

func TestHelpAndUnsupportedRuntime(t *testing.T) {
	var out, errout bytes.Buffer
	if code := Run("roomd", []string{"-h"}, &out, &errout); code != 0 {
		t.Fatalf("help code=%d: %s", code, &errout)
	}
	errout.Reset()
	if code := Run("roomd", nil, &out, &errout); code != 2 || !strings.Contains(errout.String(), "UNSUPPORTED") {
		t.Fatalf("runtime code=%d: %s", code, &errout)
	}
}
