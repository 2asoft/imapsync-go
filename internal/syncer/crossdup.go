package syncer

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/hilli/imapsync-go/internal/ident"
	"github.com/hilli/imapsync-go/internal/imapx"
	"github.com/hilli/imapsync-go/internal/pool"
	"github.com/hilli/imapsync-go/internal/retry"
)

// folderPresence tracks which destination folders hold a message identity.
// For the common single-folder case it stores only first with zero extra
// allocations; extras is allocated only when an identity exists in 2+ folders.
type folderPresence struct {
	first  string
	extras map[string]struct{}
}

func recordPresence(m map[string]folderPresence, key, folder string) {
	cur, ok := m[key]
	if !ok {
		m[key] = folderPresence{first: folder}
		return
	}
	if cur.first == folder {
		return
	}
	if cur.extras == nil {
		cur.extras = make(map[string]struct{}, 1)
	}
	cur.extras[folder] = struct{}{}
	m[key] = cur
}

func presentOutside(m map[string]folderPresence, key, excludeFolder string) bool {
	cur, ok := m[key]
	if !ok {
		return false
	}
	if cur.first != excludeFolder {
		return true
	}
	return len(cur.extras) > 0
}

// inFlightClaim tracks active copies of an identity before their APPEND
// completes. Only one destination folder may hold an in-flight claim for a
// given key at a time; competing folders wait on done until the claim either
// commits (becoming permanent) or releases (allowing a retry).
type inFlightClaim struct {
	folder string
	count  int
	done   chan struct{}
}

func claimOutsideChan(m map[string]inFlightClaim, key, excludeFolder string) <-chan struct{} {
	cur, ok := m[key]
	if ok && cur.count > 0 && cur.folder != excludeFolder {
		return cur.done
	}
	return nil
}

func addClaim(m map[string]inFlightClaim, key, folder string) {
	cur, ok := m[key]
	if !ok || cur.count <= 0 {
		m[key] = inFlightClaim{folder: folder, count: 1, done: make(chan struct{})}
		return
	}
	cur.count++
	m[key] = cur
}

func dropClaim(m map[string]inFlightClaim, key string) {
	cur, ok := m[key]
	if !ok {
		return
	}
	cur.count--
	if cur.count <= 0 {
		delete(m, key)
		close(cur.done)
	} else {
		m[key] = cur
	}
}

// crossIndex tracks message identities already present on the destination or
// currently claimed for copy by an active folder worker.
type crossIndex struct {
	mu sync.Mutex

	digests    map[string]folderPresence
	stamps     map[string]folderPresence
	messageIDs map[string]folderPresence

	inFlightDigests    map[string]inFlightClaim
	inFlightStamps     map[string]inFlightClaim
	inFlightMessageIDs map[string]inFlightClaim

	// trackUIDs is enabled during dry-run so unclaimedAdoption can compute the
	// exact unclaimed destination UIDs per folder using the same predicate as
	// live indexDestination.
	trackUIDs         bool
	folderUIDValidity map[string]uint32
	folderDigestUIDs  map[string]map[string][]uint32

	// onWait, when set by an in-package test, fires immediately before claim
	// blocks on an in-flight channel.
	onWait func()
}

func newCrossIndex() *crossIndex {
	return &crossIndex{
		digests:            make(map[string]folderPresence),
		stamps:             make(map[string]folderPresence),
		messageIDs:         make(map[string]folderPresence),
		inFlightDigests:    make(map[string]inFlightClaim),
		inFlightStamps:     make(map[string]inFlightClaim),
		inFlightMessageIDs: make(map[string]inFlightClaim),
	}
}

func newDryRunCrossIndex() *crossIndex {
	idx := newCrossIndex()
	idx.trackUIDs = true
	idx.folderUIDValidity = make(map[string]uint32)
	idx.folderDigestUIDs = make(map[string]map[string][]uint32)
	return idx
}

func (idx *crossIndex) setFolderUIDValidity(folder string, uv uint32) {
	if !idx.trackUIDs {
		return
	}
	idx.mu.Lock()
	idx.folderUIDValidity[folder] = uv
	idx.mu.Unlock()
}

func (idx *crossIndex) folderValidity(folder string) uint32 {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.folderUIDValidity[folder]
}

// unclaimedAdoption returns the count of non-weak destination messages in
// folder whose UIDs are not in claimed — matching live indexDestination.
func (idx *crossIndex) unclaimedAdoption(folder string, claimed map[uint32]struct{}) map[string]int {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	byDigest := idx.folderDigestUIDs[folder]
	if len(byDigest) == 0 {
		return nil
	}
	out := make(map[string]int, len(byDigest))
	for digest, uids := range byDigest {
		var n int
		for _, uid := range uids {
			if _, taken := claimed[uid]; !taken {
				n++
			}
		}
		if n > 0 {
			out[digest] = n
		}
	}
	return out
}

func (idx *crossIndex) addBatch(folder string, metas []imapx.MessageMeta) {
	parsed := make([]ident.Identity, len(metas))
	for i, m := range metas {
		parsed[i] = ident.Parse(m.Header)
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()
	var byDigest map[string][]uint32
	if idx.trackUIDs {
		byDigest = idx.folderDigestUIDs[folder]
		if byDigest == nil {
			byDigest = make(map[string][]uint32)
			idx.folderDigestUIDs[folder] = byDigest
		}
	}
	for i, id := range parsed {
		idx.addPermanentLocked(id, folder)
		if idx.trackUIDs && !id.Weak {
			byDigest[id.Digest] = append(byDigest[id.Digest], metas[i].UID)
		}
	}
}

func (idx *crossIndex) addPermanent(id ident.Identity, folder string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.addPermanentLocked(id, folder)
}

func (idx *crossIndex) addPermanentLocked(id ident.Identity, folder string) {
	if id.Stamp != "" {
		recordPresence(idx.stamps, id.Stamp, folder)
	}
	if id.Weak {
		return
	}
	recordPresence(idx.digests, id.Digest, folder)
	if id.MessageID != "" {
		recordPresence(idx.messageIDs, id.MessageID, folder)
	}
}

// crossMatch classifies how an identity matched a message in another
// destination folder.
type crossMatch uint8

const (
	// crossMatchNone means no other destination folder holds this identity;
	// the caller now owns the claim.
	crossMatchNone crossMatch = iota
	// crossMatchStrong means another destination folder holds a message with
	// the same 6-header digest or X-Imapsync-Go-Id stamp (same strength as
	// local adoption, eligible for --delete1 / --delete1-copy-to).
	crossMatchStrong
	// crossMatchMessageID means another destination folder matched only by
	// Message-ID while the digested headers differ; skip copying, but do not
	// delete or trash the source message.
	crossMatchMessageID
)

func (idx *crossIndex) permanentOutsideLocked(id ident.Identity, destFolder string) crossMatch {
	if id.Weak {
		if id.Stamp != "" && presentOutside(idx.stamps, id.Stamp, destFolder) {
			return crossMatchStrong
		}
		return crossMatchNone
	}
	if presentOutside(idx.digests, id.Digest, destFolder) {
		return crossMatchStrong
	}
	if presentOutside(idx.stamps, id.StampValue(), destFolder) {
		return crossMatchStrong
	}
	if id.MessageID != "" && presentOutside(idx.messageIDs, id.MessageID, destFolder) {
		return crossMatchMessageID
	}
	return crossMatchNone
}

func (idx *crossIndex) inFlightOutsideChanLocked(id ident.Identity, destFolder string) <-chan struct{} {
	if id.Weak {
		if id.Stamp == "" {
			return nil
		}
		return claimOutsideChan(idx.inFlightStamps, id.Stamp, destFolder)
	}
	if ch := claimOutsideChan(idx.inFlightDigests, id.Digest, destFolder); ch != nil {
		return ch
	}
	if ch := claimOutsideChan(idx.inFlightStamps, id.StampValue(), destFolder); ch != nil {
		return ch
	}
	if id.MessageID != "" {
		if ch := claimOutsideChan(idx.inFlightMessageIDs, id.MessageID, destFolder); ch != nil {
			return ch
		}
	}
	return nil
}

// claim atomically checks whether id already exists in another destination
// folder. If another folder holds an in-flight claim, claim waits for that
// claim to either commit (returning a non-none crossMatch) or release
// (retrying so this worker can take over if the winner vanished or failed).
// Weak unstamped identities are never skipped or claimed.
func (idx *crossIndex) claim(ctx context.Context, id ident.Identity, destFolder string) (crossMatch, error) {
	if id.Weak && id.Stamp == "" {
		return crossMatchNone, nil
	}

	for {
		idx.mu.Lock()
		if match := idx.permanentOutsideLocked(id, destFolder); match != crossMatchNone {
			idx.mu.Unlock()
			return match, nil
		}
		if waitCh := idx.inFlightOutsideChanLocked(id, destFolder); waitCh != nil {
			onWait := idx.onWait
			idx.mu.Unlock()
			if onWait != nil {
				onWait()
			}
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return crossMatchNone, ctx.Err()
			}
		}

		if id.Weak {
			addClaim(idx.inFlightStamps, id.Stamp, destFolder)
		} else {
			addClaim(idx.inFlightDigests, id.Digest, destFolder)
			addClaim(idx.inFlightStamps, id.StampValue(), destFolder)
			if id.MessageID != "" {
				addClaim(idx.inFlightMessageIDs, id.MessageID, destFolder)
			}
		}
		idx.mu.Unlock()
		return crossMatchNone, nil
	}
}

// commit converts a prior claim into permanent presence in destFolder.
// Permanent presence is recorded before the in-flight channel is closed so
// any waiting worker observes the committed copy immediately.
func (idx *crossIndex) commit(id ident.Identity, destFolder string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	idx.addPermanentLocked(id, destFolder)
	idx.releaseLocked(id)
}

// release withdraws a prior claim after a failed or cancelled copy, waking
// any competing worker waiting on the same identity.
func (idx *crossIndex) release(id ident.Identity) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.releaseLocked(id)
}

func (idx *crossIndex) releaseLocked(id ident.Identity) {
	if id.Weak {
		if id.Stamp != "" {
			dropClaim(idx.inFlightStamps, id.Stamp)
		}
		return
	}
	dropClaim(idx.inFlightDigests, id.Digest)
	dropClaim(idx.inFlightStamps, id.StampValue())
	if id.MessageID != "" {
		dropClaim(idx.inFlightMessageIDs, id.MessageID)
	}
}

// claimForDryRun atomically checks whether id would be skipped as a
// cross-folder duplicate during a dry run. Callers check unclaimed local
// adoption first, matching live sync's adoption-before-cross-duplicate order.
func (idx *crossIndex) claimForDryRun(id ident.Identity, destFolder string) crossMatch {
	if id.Weak && id.Stamp == "" {
		return crossMatchNone
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	if match := idx.permanentOutsideLocked(id, destFolder); match != crossMatchNone {
		return match
	}
	idx.addPermanentLocked(id, destFolder)
	return crossMatchNone
}

// buildCrossIndex opens every selectable destination folder read-only via
// EXAMINE and indexes all message identities found there.
func (s *Syncer) buildCrossIndex(ctx context.Context) error {
	s.log.Info("indexing destination folders for --skip-cross-duplicates")

	var boxes []imapx.Folder
	err := crossRetry(ctx, s.opts.Retry, func() error {
		lease, err := s.dst.Acquire(ctx, "")
		if err != nil {
			return err
		}
		listed, err := lease.Conn().ListFolders(ctx, imapx.ListOptions{})
		lease.Release(err)
		if err != nil {
			return err
		}
		boxes = listed
		return nil
	})
	if err != nil {
		return fmt.Errorf("building cross-duplicate index: listing destination folders: %w", err)
	}

	var names []string
	for _, b := range boxes {
		if b.Selectable {
			names = append(names, b.Name)
		}
	}
	slices.Sort(names)

	var idx *crossIndex
	if s.opts.DryRun {
		idx = newDryRunCrossIndex()
	} else {
		idx = newCrossIndex()
	}
	var totalMu sync.Mutex
	var total int

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(s.dst.Cap(), 1))
	for _, name := range names {
		g.Go(func() error {
			count, uv, scanErr := scanDestFolderReadOnly(gctx, s.dst, name, s.opts.Retry, func(metas []imapx.MessageMeta) {
				idx.addBatch(name, metas)
			})
			if scanErr != nil {
				return fmt.Errorf("building cross-duplicate index for %q: %w", name, scanErr)
			}
			idx.setFolderUIDValidity(name, uv)
			totalMu.Lock()
			total += count
			totalMu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}

	s.crossIndex = idx
	s.log.Info("cross-duplicate index ready", "dest_folders", len(names), "messages", total)
	return nil
}

func scanDestFolderReadOnly(
	ctx context.Context,
	p *pool.Pool,
	mailbox string,
	policy retry.Policy,
	handle func([]imapx.MessageMeta),
) (int, uint32, error) {
	var uids []uint32
	var uidValidity uint32
	err := crossRetry(ctx, policy, func() error {
		lease, err := p.Acquire(ctx, "")
		if err != nil {
			return err
		}
		lease.InvalidateSelection()
		box, err := lease.Conn().Select(ctx, mailbox, imapx.SelectOptions{ReadOnly: true})
		if err != nil {
			lease.Release(err)
			return err
		}
		got, err := lease.Conn().AllUIDs(ctx)
		lease.Release(err)
		if err != nil {
			return err
		}
		uids = got
		uidValidity = box.UIDValidity
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	if len(uids) == 0 {
		return 0, uidValidity, nil
	}

	if len(uids) <= metaBatch {
		metas, err := fetchDestBatchReadOnly(ctx, p, mailbox, uidValidity, uids, policy)
		if err != nil {
			return 0, uidValidity, err
		}
		handle(metas)
		return len(metas), uidValidity, nil
	}

	var totalMu sync.Mutex
	var total int
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(p.Cap(), 1))
	for start := 0; start < len(uids); start += metaBatch {
		chunk := uids[start:min(start+metaBatch, len(uids))]
		g.Go(func() error {
			metas, err := fetchDestBatchReadOnly(gctx, p, mailbox, uidValidity, chunk, policy)
			if err != nil {
				return err
			}
			handle(metas)
			totalMu.Lock()
			total += len(metas)
			totalMu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return total, uidValidity, err
	}
	return total, uidValidity, nil
}

func fetchDestBatchReadOnly(
	ctx context.Context,
	p *pool.Pool,
	mailbox string,
	expectedUIDValidity uint32,
	uids []uint32,
	policy retry.Policy,
) ([]imapx.MessageMeta, error) {
	var metas []imapx.MessageMeta
	err := crossRetry(ctx, policy, func() error {
		lease, err := p.Acquire(ctx, "")
		if err != nil {
			return err
		}
		lease.InvalidateSelection()
		box, err := lease.Conn().Select(ctx, mailbox, imapx.SelectOptions{ReadOnly: true})
		if err != nil {
			lease.Release(err)
			return err
		}
		if expectedUIDValidity != 0 && box.UIDValidity != expectedUIDValidity {
			err = fmt.Errorf("mailbox %q UIDVALIDITY changed during scan (%d -> %d)",
				mailbox, expectedUIDValidity, box.UIDValidity)
			lease.Release(nil)
			return err
		}
		got, err := lease.Conn().FetchMeta(ctx, uids, ident.FetchFields)
		lease.Release(err)
		if err != nil {
			return err
		}
		metas = got
		return nil
	})
	return metas, err
}

func crossRetry(ctx context.Context, policy retry.Policy, fn func() error) error {
	if policy.Attempts <= 0 {
		policy = retry.Default()
	}
	var lastErr error
	for attempt := 0; attempt < policy.Attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fn()
		if err == nil {
			return nil
		}
		lastErr = err
		kind := retry.Classify(err)
		if kind == retry.Stop || kind == retry.Skip {
			return err
		}
		if attempt+1 < policy.Attempts {
			if waitErr := policy.Wait(ctx, kind, attempt); waitErr != nil {
				return waitErr
			}
		}
	}
	return lastErr
}
