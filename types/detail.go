package types

import "strings"

// DetailSeparator separates DynamoDB's own error text from minidyn-only debug detail.
// DynamoDB never produces it, and the parity normalizer strips from its last occurrence.
const DetailSeparator = " | "

// Detail renders minidyn-only debug detail as " | key: value; key: value" from alternating
// keys and values. A dangling key gets an empty value. It returns "" without pairs, so it
// can be appended to a message (or to a %w wrapped error) unconditionally.
func Detail(kv ...string) string {
	if len(kv) == 0 {
		return ""
	}

	var b strings.Builder

	b.WriteString(DetailSeparator)

	for i := 0; i < len(kv); i += 2 {
		if i > 0 {
			b.WriteString("; ")
		}

		b.WriteString(kv[i])
		b.WriteString(": ")

		if i+1 < len(kv) {
			writeDetailValue(&b, kv[i+1])
		}
	}

	return b.String()
}

// writeDetailValue writes a detail value with every "|" escaped as `\|`, so a value such as a
// key or a table name never carries the separator that strippers cut at. A value without "|"
// is written as is, with no allocation.
func writeDetailValue(b *strings.Builder, v string) {
	if !strings.Contains(v, "|") {
		b.WriteString(v)

		return
	}

	for i := range len(v) {
		if v[i] == '|' {
			b.WriteByte('\\')
		}

		b.WriteByte(v[i])
	}
}

// WithDetail returns msg followed by minidyn-only debug detail (see Detail). msg must be
// DynamoDB's exact text.
func WithDetail(msg string, kv ...string) string {
	return msg + Detail(kv...)
}
