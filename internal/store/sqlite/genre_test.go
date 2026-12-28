package sqlite

import (
	"path/filepath"
	"strings"
	"testing"

	"sheffield-live/internal/genre"
)

func TestSaveGenreRuleRejectsActiveKey(t *testing.T) {
	for _, key := range []string{"", "jazz"} {
		t.Run("key="+key, func(t *testing.T) {
			st := openGenreStore(t)
			before := jazzRule(t, st)
			input := genre.RuleInput{Key: key, Name: "Jazz", Pattern: "brand new"}
			err := st.SaveGenreRule(t.Context(), input)
			if err == nil || !strings.Contains(err.Error(), "already exists") {
				t.Errorf("duplicate Add error = %v, want key already exists", err)
			}
			if after := jazzRule(t, st); after != before {
				t.Errorf("duplicate Add changed rule from %+v to %+v", before, after)
			}
		})
	}
}

func TestSaveGenreRuleRevivesDeletedKey(t *testing.T) {
	st := openGenreStore(t)
	before := jazzRule(t, st)
	if err := st.DeleteGenreRule(t.Context(), before.ID); err != nil {
		t.Fatal(err)
	}
	input := genre.RuleInput{Name: "Jazz", Pattern: "new jazz", Enabled: true}
	if err := st.SaveGenreRule(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	got := jazzRule(t, st)
	if got.ID != before.ID || got.Pattern != input.Pattern || !got.Enabled || !got.AdminModified {
		t.Fatalf("revived rule = %+v, want updated rule with ID %d", got, before.ID)
	}
}

func openGenreStore(t *testing.T) *Store {
	t.Helper()
	st, err := Open(filepath.Join(t.TempDir(), "genres.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func jazzRule(t *testing.T, st *Store) genre.Rule {
	t.Helper()
	rules, err := st.ListGenreRules(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, rule := range rules {
		if rule.Key == "jazz" {
			return rule
		}
	}
	t.Fatal("missing jazz rule")
	return genre.Rule{}
}
