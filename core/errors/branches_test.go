package errors_test

import (
	"errors"
	"slices"
	"testing"

	coreerrors "github.com/Luo-root/pulse/core/errors"
)

func TestAllBranches(t *testing.T) {
	first := errors.New("first match")
	last := errors.New("last match")
	failure := errors.New("does not match")
	for _, tc := range []struct {
		name     string
		branches []error
		seen     []error
		matched  bool
	}{
		{name: "empty"},
		{name: "all nil", branches: []error{nil, nil}},
		{
			name:     "matches in order",
			branches: []error{nil, first, nil, last},
			seen:     []error{first, last},
			matched:  true,
		},
		{
			name:     "stops at first mismatch",
			branches: []error{first, failure, last},
			seen:     []error{first, failure},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen []error
			matched := coreerrors.AllBranches(tc.branches, func(branch error) bool {
				seen = append(seen, branch)
				return branch != failure
			})
			if matched != tc.matched || !slices.Equal(seen, tc.seen) {
				t.Fatalf("matched = %t, seen = %v; want %t, %v", matched, seen, tc.matched, tc.seen)
			}
		})
	}
}
