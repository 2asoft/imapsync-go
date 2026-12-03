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

	claimedA, err := idx.claim(context.Background(), id, "FolderA")
	if err != nil || !claimedA {
		t.Fatalf("FolderA claim got (%v, %v), want (true, nil)", claimedA, err)
	}

	// Act: FolderB blocks on FolderA's in-flight claim, then FolderA releases.
	bDone := make(chan bool, 1)
	go func() {
		ok, err := idx.claim(context.Background(), id, "FolderB")
		if err != nil {
			bDone <- false
			return
		}
		bDone <- ok
	}()

	<-waiting
	idx.release(id)

	// Assert: FolderB wins the claim after FolderA releases.
	if got := <-bDone; !got {
		t.Fatalf("FolderB did not take over claim after FolderA released")
	}

	// Act: FolderC blocks on FolderB's claim, then FolderB commits.
	cDone := make(chan bool, 1)
	go func() {
		ok, err := idx.claim(context.Background(), id, "FolderC")
		if err != nil {
			cDone <- true
			return
		}
		cDone <- ok
	}()

	<-waiting
	idx.commit(id, "FolderB")

	// Assert: FolderC sees the committed copy and skips it.
	if got := <-cDone; got {
		t.Fatalf("FolderC claimed message after FolderB committed it")
	}
}
