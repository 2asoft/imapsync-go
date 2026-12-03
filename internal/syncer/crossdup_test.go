package syncer_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/hilli/imapsync-go/internal/folder"
	"github.com/hilli/imapsync-go/internal/ident"
	"github.com/hilli/imapsync-go/internal/imapx"
	"github.com/hilli/imapsync-go/internal/syncer"
)

func TestSkipCrossDuplicatesCopiesOnlyMissingMessagesFromAllMail(t *testing.T) {
	t.Parallel()

	// Arrange
	h := newHarness(t, rev2Caps(), "All Mail")
	for _, name := range []string{"Archive", "Sent Items"} {
		if err := h.dst.user.Create(name, nil); err != nil {
			t.Fatalf("creating dest %q: %v", name, err)
		}
	}

	inArchive := []byte("Message-ID: <in-archive@example.test>\r\nDate: Mon, 06 Jan 2025 10:00:00 +0000\r\nFrom: a@example.test\r\nSubject: Archived\r\n\r\nbody 1\r\n")
	noMsgID := []byte("Date: Tue, 07 Jan 2025 11:00:00 +0000\r\nFrom: b@example.test\r\nSubject: Stamped\r\n\r\nbody 2\r\n")
	noMsgIDStamped := append(ident.StampBytes(ident.Parse(noMsgID).StampValue()), noMsgID...)
	missing := []byte("Message-ID: <missing@example.test>\r\nDate: Wed, 08 Jan 2025 12:00:00 +0000\r\nFrom: c@example.test\r\nSubject: Missing\r\n\r\nbody 3\r\n")

	h.src.stuff(t, "All Mail", inArchive)
	h.src.stuff(t, "All Mail", noMsgID)
	h.src.stuff(t, "All Mail", missing)

	h.dst.stuff(t, "Archive", inArchive)
	h.dst.stuff(t, "Sent Items", noMsgIDStamped)

	opts := func(o *syncer.Options) {
		o.Folders = folder.Options{
			IncludeVirtual: true,
			Only:           []string{"All Mail"},
			Mappings:       map[string]string{"All Mail": "Recovered"},
		}
		o.SkipCrossDuplicates = true
	}

	// Act
	report := h.run(t, opts)

	// Assert
	if len(report.Folders) != 1 {
		t.Fatalf("got %d folder reports, want 1", len(report.Folders))
	}
	fr := report.Folders[0]
	if fr.Copied != 1 || fr.CrossDuplicates != 2 || fr.Failed != 0 {
		t.Fatalf("got (copied=%d crossDup=%d failed=%d), want (1, 2, 0)", fr.Copied, fr.CrossDuplicates, fr.Failed)
	}
	got := h.dst.contents(t, "Recovered")
	if len(got) != 1 || got[0] != string(missing) {
		t.Fatalf("Recovered holds %d messages (%q), want only missing message", len(got), got)
	}

	// Re-run must be idempotent: 0 copied, 1 already done, 2 cross-duplicates.
	rerun := h.run(t, opts)
	fr2 := rerun.Folders[0]
	if fr2.Copied != 0 || fr2.AlreadyDone != 1 || fr2.CrossDuplicates != 2 || fr2.Failed != 0 {
		t.Fatalf("rerun got (copied=%d already=%d crossDup=%d failed=%d), want (0, 1, 2, 0)",
			fr2.Copied, fr2.AlreadyDone, fr2.CrossDuplicates, fr2.Failed)
	}
}

func TestSkipCrossDuplicatesDryRunWorksWhenDestFolderDoesNotExistYet(t *testing.T) {
	t.Parallel()

	// Arrange
	h := newHarness(t, rev2Caps(), "All Mail")
	if err := h.dst.user.Create("Archive", nil); err != nil {
		t.Fatalf("creating dest Archive: %v", err)
	}

	inArchive := []byte("Message-ID: <arch@example.test>\r\nDate: Mon, 06 Jan 2025 10:00:00 +0000\r\nFrom: a@example.test\r\nSubject: Archived\r\n\r\nbody\r\n")
	missing := []byte("Message-ID: <miss@example.test>\r\nDate: Tue, 07 Jan 2025 11:00:00 +0000\r\nFrom: b@example.test\r\nSubject: Missing\r\n\r\nbody\r\n")

	h.src.stuff(t, "All Mail", inArchive)
	h.src.stuff(t, "All Mail", missing)
	h.dst.stuff(t, "Archive", inArchive)

	// Act
	report := h.run(t, func(o *syncer.Options) {
		o.DryRun = true
		o.Folders = folder.Options{
			IncludeVirtual: true,
			Only:           []string{"All Mail"},
			Mappings:       map[string]string{"All Mail": "Recovered"},
		}
		o.SkipCrossDuplicates = true
	})

	// Assert
	fr := report.Folders[0]
	if fr.Copied != 1 || fr.CrossDuplicates != 1 || fr.Failed != 0 {
		t.Fatalf("dry-run got (copied=%d crossDup=%d failed=%d), want (1, 1, 0)", fr.Copied, fr.CrossDuplicates, fr.Failed)
	}
	conn := h.dst.dial(t)
	defer func() { _ = conn.Close() }()
	boxes, err := conn.ListFolders(context.Background(), imapx.ListOptions{})
	if err != nil {
		t.Fatalf("listing dest folders: %v", err)
	}
	for _, b := range boxes {
		if b.Name == "Recovered" {
			t.Fatalf("dry-run created destination folder Recovered")
		}
	}
}

func TestSkipCrossDuplicatesDoesNotSkipCopiesOnlyInSameDestFolder(t *testing.T) {
	t.Parallel()

	// Arrange
	h := newHarness(t, rev2Caps())
	msg := []byte("Message-ID: <dup@example.test>\r\nDate: Wed, 08 Jan 2025 10:00:00 +0000\r\nFrom: a@example.test\r\nSubject: Same folder\r\n\r\nbody\r\n")
	h.src.stuff(t, "INBOX", msg)
	h.src.stuff(t, "INBOX", msg)
	h.dst.stuff(t, "INBOX", msg)

	// Act
	report := h.run(t, func(o *syncer.Options) {
		o.SyncDuplicates = true
		o.SkipCrossDuplicates = true
	})

	// Assert
	fr := report.Folders[0]
	if fr.Adopted != 1 || fr.Copied != 1 || fr.CrossDuplicates != 0 {
		t.Fatalf("got (adopted=%d copied=%d crossDup=%d), want (1, 1, 0)", fr.Adopted, fr.Copied, fr.CrossDuplicates)
	}
	if got := len(h.dst.contents(t, "INBOX")); got != 2 {
		t.Fatalf("dest INBOX holds %d messages, want 2", got)
	}
}

func TestSkipCrossDuplicatesDeduplicatesConcurrentlyAcrossFolders(t *testing.T) {
	t.Parallel()

	// Arrange
	h := newHarness(t, rev2Caps(), "All Mail")
	const n = 50
	for i := 0; i < n; i++ {
		msg := []byte(fmt.Sprintf(
			"Message-ID: <m-%d@example.test>\r\nDate: Thu, 09 Jan 2025 10:%02d:00 +0000\r\nFrom: a@example.test\r\nSubject: Msg %d\r\n\r\nbody %d\r\n",
			i, i%60, i, i,
		))
		h.src.stuff(t, "INBOX", msg)
		h.src.stuff(t, "All Mail", msg)
	}

	// Act (dry-run)
	dryReport := h.run(t, func(o *syncer.Options) {
		o.DryRun = true
		o.Folders = folder.Options{IncludeVirtual: true}
		o.SkipCrossDuplicates = true
	})

	// Assert (dry-run)
	dryCopied, _, dryFailed := dryReport.Totals()
	if dryCopied != n || dryReport.CrossDuplicates() != n || dryFailed != 0 {
		t.Fatalf("dry-run got (copied=%d crossDup=%d failed=%d), want (%d, %d, 0)",
			dryCopied, dryReport.CrossDuplicates(), dryFailed, n, n)
	}

	// Act (real run)
	report := h.run(t, func(o *syncer.Options) {
		o.Folders = folder.Options{IncludeVirtual: true}
		o.SkipCrossDuplicates = true
	})

	// Assert (real run)
	copied, _, failed := report.Totals()
	if copied != n || report.CrossDuplicates() != n || failed != 0 {
		t.Fatalf("real run got (copied=%d crossDup=%d failed=%d), want (%d, %d, 0)",
			copied, report.CrossDuplicates(), failed, n, n)
	}
	totalDest := len(h.dst.contents(t, "INBOX")) + len(h.dst.contents(t, "All Mail"))
	if totalDest != n {
		t.Fatalf("destination holds %d total messages across INBOX and All Mail, want %d", totalDest, n)
	}
}

func TestSkipCrossDuplicatesRejectsDelete2(t *testing.T) {
	t.Parallel()

	// Arrange
	h := newHarness(t, rev2Caps())
	s := syncer.New(
		pooled(t, 1, readOnly, h.src.dialFunc(t, nil)),
		pooled(t, 1, imapx.SelectOptions{}, h.dst.dialFunc(t, nil)),
		h.db, nil, syncer.Options{
			PairID:              "test",
			Delete2:             true,
			SkipCrossDuplicates: true,
		},
	)

	// Act
	_, err := s.Run(context.Background())

	// Assert
	if err == nil {
		t.Fatalf("expected error when combining --delete2 and --skip-cross-duplicates, got nil")
	}
	if !strings.Contains(err.Error(), "--delete2 and --skip-cross-duplicates cannot be used together") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSkipCrossDuplicatesDryRunRespectsLocalAdoptionForDelete1(t *testing.T) {
	t.Parallel()

	// Arrange
	h := newHarness(t, rev2Caps())
	if err := h.dst.user.Create("Archive", nil); err != nil {
		t.Fatalf("creating dest Archive: %v", err)
	}
	msg := []byte("Message-ID: <both@example.test>\r\nDate: Fri, 10 Jan 2025 10:00:00 +0000\r\nFrom: a@example.test\r\nSubject: In both\r\n\r\nbody\r\n")
	// Two identical source messages, one local copy in dest INBOX and one copy
	// in dest Archive. Live sync adopts the single INBOX copy (1 eligible for
	// --delete1) and skips the second as a cross-duplicate.
	h.src.stuff(t, "INBOX", msg)
	h.src.stuff(t, "INBOX", msg)
	h.dst.stuff(t, "INBOX", msg)
	h.dst.stuff(t, "Archive", msg)

	// Act
	report := h.run(t, func(o *syncer.Options) {
		o.DryRun = true
		o.Delete1 = true
		o.SkipCrossDuplicates = true
	})

	// Assert
	fr := report.Folders[0]
	if fr.Copied != 0 || fr.Adopted != 1 || fr.CrossDuplicates != 1 || fr.DeletedSource != 1 {
		t.Fatalf("dry-run got (copied=%d adopted=%d crossDup=%d deletedSource=%d), want (0, 1, 1, 1)",
			fr.Copied, fr.Adopted, fr.CrossDuplicates, fr.DeletedSource)
	}
}

func TestSkipCrossDuplicatesDryRunExcludesAlreadyClaimedDestUIDs(t *testing.T) {
	t.Parallel()

	// Arrange: sync one INBOX message so the folder has completed a sync and
	// its destination UID is claimed in the state DB, then add an identical
	// message to source INBOX, an extra unclaimed copy to dest INBOX, and a
	// copy to dest Archive.
	h := newHarness(t, rev2Caps())
	if err := h.dst.user.Create("Archive", nil); err != nil {
		t.Fatalf("creating dest Archive: %v", err)
	}
	msg := []byte("Message-ID: <resumed@example.test>\r\nDate: Sat, 11 Jan 2025 10:00:00 +0000\r\nFrom: a@example.test\r\nSubject: Resumed\r\n\r\nbody\r\n")
	h.src.stuff(t, "INBOX", msg)
	h.run(t)

	h.src.stuff(t, "INBOX", msg)
	h.dst.stuff(t, "INBOX", msg)
	h.dst.stuff(t, "Archive", msg)

	// Act (dry-run)
	dryReport := h.run(t, func(o *syncer.Options) {
		o.DryRun = true
		o.Delete1 = true
		o.SkipCrossDuplicates = true
	})

	// Assert (dry-run): because INBOX already completed a sync with unchanged
	// UIDVALIDITY, live sync skips bulk adoption, classifies the new source UID
	// as a cross-duplicate (via Archive), and deletes only the previously
	// synced UID. Dry-run must predict the same counts.
	dryFR := dryReport.Folders[0]
	if dryFR.AlreadyDone != 1 || dryFR.Copied != 0 || dryFR.CrossDuplicates != 1 || dryFR.DeletedSource != 1 {
		t.Fatalf("dry-run got (already=%d copied=%d crossDup=%d deletedSource=%d), want (1, 0, 1, 1)",
			dryFR.AlreadyDone, dryFR.Copied, dryFR.CrossDuplicates, dryFR.DeletedSource)
	}

	// Act (live)
	liveReport := h.run(t, func(o *syncer.Options) {
		o.Delete1 = true
		o.SkipCrossDuplicates = true
	})

	// Assert (live matches dry-run)
	liveFR := liveReport.Folders[0]
	if liveFR.AlreadyDone != dryFR.AlreadyDone || liveFR.Copied != dryFR.Copied ||
		liveFR.CrossDuplicates != dryFR.CrossDuplicates || liveFR.DeletedSource != dryFR.DeletedSource {
		t.Fatalf("live (already=%d copied=%d crossDup=%d deletedSource=%d) != dry-run (%d, %d, %d, %d)",
			liveFR.AlreadyDone, liveFR.Copied, liveFR.CrossDuplicates, liveFR.DeletedSource,
			dryFR.AlreadyDone, dryFR.Copied, dryFR.CrossDuplicates, dryFR.DeletedSource)
	}
}
