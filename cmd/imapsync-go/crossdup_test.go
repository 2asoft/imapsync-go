package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestSyncSkipCrossDuplicatesDryRunAndRealRun(t *testing.T) {
	// Arrange
	t.Setenv("TEST_IMAP_PASSWORD", cliPassword)
	srcAddr, srcUser := startAccount(t, "All Mail")
	dstAddr, dstUser := startAccount(t, "Archive")

	archived := cliMessage("archived", "archived@example.test")
	missing := cliMessage("missing", "missing@example.test")
	stuffBody(t, srcUser, "All Mail", archived)
	stuffBody(t, srcUser, "All Mail", missing)
	stuffBody(t, dstUser, "Archive", archived)

	stateFile := filepath.Join(t.TempDir(), "state.db")
	baseArgs := []string{
		"sync",
		"--source-url", "imap+insecure://" + cliUser + "@" + srcAddr,
		"--source-password-env", "TEST_IMAP_PASSWORD",
		"--dest-url", "imap+insecure://" + cliUser + "@" + dstAddr,
		"--dest-password-env", "TEST_IMAP_PASSWORD",
		"--state", stateFile,
		"--include-virtual",
		"--folder", "All Mail",
		"--map", "All Mail=Recovered",
		"--skip-cross-duplicates",
		"--log-level", "error",
	}

	// Act (dry-run)
	dryOut := runCLI(t, append(append([]string{}, baseArgs...), "--dry-run"))

	// Assert (dry-run)
	if !strings.Contains(dryOut, "CROSS-DUP") || !strings.Contains(dryOut, "1 cross-duplicates skipped") {
		t.Fatalf("dry-run output missing cross-duplicate report:\n%s", dryOut)
	}
	if !strings.Contains(dryOut, "1 to copy") {
		t.Fatalf("dry-run output expected 1 to copy:\n%s", dryOut)
	}

	// Act (real run)
	out := runCLI(t, baseArgs)

	// Assert (real run)
	if !strings.Contains(out, "1 copied") || !strings.Contains(out, "1 cross-duplicates skipped") {
		t.Fatalf("sync output unexpected:\n%s", out)
	}
	if got := countMessages(t, dstUser, "Recovered"); got != 1 {
		t.Fatalf("Recovered holds %d messages, want 1", got)
	}
}
