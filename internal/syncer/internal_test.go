package syncer

import (
	"slices"
	"testing"

	"github.com/hilli/imapsync-go/internal/ident"
	"github.com/hilli/imapsync-go/internal/imapx"
)

// TestCopyableFlagsDropsRecent is white-box because the property is invisible
// from outside: the destination sets \Recent on arrival regardless, so a copied
// \Recent and a server-assigned one look identical at the far end. The only
// place the distinction exists is here.
func TestCopyableFlagsDropsRecent(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		in   []string
		want []string
	}{
		{"nothing to drop", []string{"\\Seen", "\\Flagged"}, []string{"\\Seen", "\\Flagged"}},
		{"drops Recent", []string{"\\Seen", "\\Recent", "\\Answered"}, []string{"\\Seen", "\\Answered"}},
		{"case insensitive", []string{"\\recent", "\\Seen"}, []string{"\\Seen"}},
		{"keeps keywords", []string{"$Junk", "NonJunk", "\\Recent"}, []string{"$Junk", "NonJunk"}},
		{"no flags at all", nil, []string{}},
		{"only Recent", []string{"\\Recent"}, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := copyableFlags(tc.in); !slices.Equal(got, tc.want) {
				t.Errorf("copyableFlags(%v) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

func TestCopyableFlagsForPermanentFlags(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		in        []string
		permanent []string
		want      []string
	}{
		{
			name:      "empty permanent flags keeps all non-Recent",
			in:        []string{"\\Seen", "$Custom", "\\Recent"},
			permanent: nil,
			want:      []string{"\\Seen", "$Custom"},
		},
		{
			name:      "wildcard allows custom keywords and system flags",
			in:        []string{"\\Seen", "\\Flagged", "$Forwarded", "\\Recent"},
			permanent: []string{"\\Seen", "\\*"},
			want:      []string{"\\Seen", "\\Flagged", "$Forwarded"},
		},
		{
			name:      "explicit empty permanent flags drops all flags",
			in:        []string{"\\Seen", "\\Deleted", "$Forwarded"},
			permanent: []string{},
			want:      []string{},
		},
		{
			name:      "without wildcard drops unsupported keywords",
			in:        []string{"\\Seen", "$Forwarded", "\\Flagged", "$Junk"},
			permanent: []string{"\\Seen", "\\Answered", "\\Flagged", "\\Deleted", "\\Draft"},
			want:      []string{"\\Seen", "\\Flagged"},
		},
		{
			name:      "case-insensitive match against permanent flags",
			in:        []string{"\\seen", "$forwarded"},
			permanent: []string{"\\Seen", "$Forwarded"},
			want:      []string{"\\seen", "$forwarded"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			// Act
			got := copyableFlagsFor(tc.in, tc.permanent)

			// Assert
			if !slices.Equal(got, tc.want) {
				t.Errorf("copyableFlagsFor(%v, %v) = %v, want %v", tc.in, tc.permanent, got, tc.want)
			}
		})
	}
}

// TestTakeConsumesOneMatch is the multiplicity rule at unit level: two identical
// destination messages can satisfy two source messages, and no more.
func TestTakeConsumesOneMatch(t *testing.T) {
	t.Parallel()

	index := adoption{"abc": {{uid: 7}, {uid: 9}}}
	id := identityOf("abc")

	if got, ok := index.take(id); !ok || got.uid != 7 {
		t.Errorf("first take = %+v, %v; want uid 7, true", got, ok)
	}
	if got, ok := index.take(id); !ok || got.uid != 9 {
		t.Errorf("second take = %+v, %v; want uid 9, true", got, ok)
	}
	if got, ok := index.take(id); ok {
		t.Errorf("third take = %+v, %v; want nothing left", got, ok)
	}
}

func TestTakeRefusesUnknownIdentities(t *testing.T) {
	t.Parallel()

	index := adoption{"abc": {{uid: 7}}}
	if got, ok := index.take(identityOf("zzz")); ok {
		t.Errorf("take(unknown) = %+v, %v; want no match", got, ok)
	}

	// And a nil index, which is what an empty destination produces.
	var empty adoption
	if got, ok := empty.take(identityOf("abc")); ok {
		t.Errorf("take on an unbuilt index = %+v, %v; want no match", got, ok)
	}
}

func identityOf(digest string) ident.Identity {
	return ident.Identity{Digest: digest}
}

// TestDeduplicationSkipsMailboxesThatCannotBeOpened is white-box because the
// in-memory server used everywhere else cannot produce a \Noselect mailbox.
// Real ones do -- Courier's INBOX. and Dovecot's namespace nodes are hierarchy
// nodes holding no messages -- and SELECT on one fails, so without this the
// command would report a failure and exit non-zero on every server that has a
// folder tree. A black-box test would prove only that the fake server has none.
func TestDeduplicationSkipsMailboxesThatCannotBeOpened(t *testing.T) {
	t.Parallel()

	targets, skips := DedupSelection{}.apply([]imapx.Folder{
		{Name: "Lists", Selectable: false},
		{Name: "Lists/go", Selectable: true},
	})

	if !slices.Equal(targets, []string{"Lists/go"}) {
		t.Errorf("would examine %v, want only the mailbox that can be opened", targets)
	}
	if len(skips) != 1 || skips[0].Dest != "Lists" {
		t.Fatalf("skipped %v, want the \\Noselect node", skips)
	}
	if skips[0].Reason == "" {
		t.Error("skipped a mailbox without saying why")
	}
}
