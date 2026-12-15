package language

import (
	"strings"
	"unicode/utf8"
)

// foldBuffer is the longest word lookupFold upper-cases on the stack; longer ones are no keyword
// or reserved word anyway, and go through strings.ToUpper.
const foldBuffer = 32

// lookupFold looks s up in m, whose keys are upper case, whatever the case of s. An ASCII word of
// up to foldBuffer bytes is upper-cased on the stack, so the lookup allocates nothing; any other
// goes through strings.ToUpper, which also folds the few non-ASCII letters whose upper case is
// ASCII.
func lookupFold[V any](m map[string]V, s string) (V, bool) {
	if len(s) <= foldBuffer && isASCII(s) {
		var buf [foldBuffer]byte

		for i := range len(s) {
			c := s[i]
			if 'a' <= c && c <= 'z' {
				c -= 'a' - 'A'
			}

			buf[i] = c
		}

		v, ok := m[string(buf[:len(s)])]

		return v, ok
	}

	v, ok := m[strings.ToUpper(s)]

	return v, ok
}

func isASCII(s string) bool {
	for i := range len(s) {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}

	return true
}

// updateClause is the update clause keyword (SET, REMOVE, ADD or DELETE) that text spells, in
// upper case, whatever its case.
func updateClause(text string) (string, bool) {
	for _, clause := range [...]string{"SET", "REMOVE", "ADD", "DELETE"} {
		if strings.EqualFold(text, clause) {
			return clause, true
		}
	}

	return "", false
}
