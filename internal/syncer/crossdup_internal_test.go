package syncer

import (
	"context"
	"testing"

	"github.com/hilli/imapsync-go/internal/ident"
)

func TestCrossIndexWaiterTakesOverOnReleaseAndSkipsOnCommit(t *testing.T) {
	t.Parallel()

	// Arrange
	waiting := make(chan struct{}, 2)
	idx := newCrossIndex()
	idx.onWait = func() { waiting <- struct{}{} }
	id := ident.Parse([]byte("Message-ID: <race@example.test>\r\nDate: Fri, 10 Jan 2025 10:00:00 +0000\r\nFrom: a@example.test\r\nSubject: Race\r\n\r\n"))

	matchA, err := idx.claim(context.Background(), id, "FolderA")
	if err != nil || matchA != crossMatchNone {
		t.Fatalf("FolderA claim got (%v, %v), want (crossMatchNone, nil)", matchA, err)
	}

	// Act: FolderB blocks on FolderA's in-flight claim, then FolderA releases.
	bDone := make(chan crossMatch, 1)
	go func() {
		match, err := idx.claim(context.Background(), id, "FolderB")
		if err != nil {
			bDone <- crossMatchMessageID
			return
		}
		bDone <- match
	}()

	<-waiting
	idx.release(id)

	// Assert: FolderB wins the claim after FolderA releases.
	if got := <-bDone; got != crossMatchNone {
		t.Fatalf("FolderB got %v after FolderA released, want crossMatchNone", got)
	}

	// Act: FolderC blocks on FolderB's claim, then FolderB commits.
	cDone := make(chan crossMatch, 1)
	go func() {
		match, err := idx.claim(context.Background(), id, "FolderC")
		if err != nil {
			cDone <- crossMatchNone
			return
		}
		cDone <- match
	}()

	<-waiting
	idx.commit(id, "FolderB")

	// Assert: FolderC sees the committed copy as a strong match and skips it.
	if got := <-cDone; got != crossMatchStrong {
		t.Fatalf("FolderC got %v after FolderB committed, want crossMatchStrong", got)
	}
}
