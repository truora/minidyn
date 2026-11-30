package main

import (
	"bufio"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The section of docs/operations.md that lists the unsupported operations sits between these
// markers and is generated from the "operation" lines of the allowlist (-check, -write-docs).
const (
	docsBegin = "<!-- BEGIN GENERATED: unsupported operations (go run ./tools/parity-surface -write-docs) -->"
	docsEnd   = "<!-- END GENERATED -->"
)

// operationGroup is the operations the allowlist lists under one comment block.
type operationGroup struct {
	Title      string
	Operations []string
}

// groupParser collects the operations of the allowlist under their comment blocks.
type groupParser struct {
	groups        []operationGroup
	comment       []string
	inBlock       bool
	paragraphDone bool
	current       int
}

// addComment records a comment line; a new block starts after any other line.
func (p *groupParser) addComment(text string) {
	if !p.inBlock {
		p.comment, p.inBlock, p.paragraphDone, p.current = nil, true, false, -1
	}

	// The first paragraph of the block (up to an empty "#" line) is the title.
	switch c := strings.TrimSpace(strings.TrimPrefix(text, "#")); {
	case c == "":
		p.paragraphDone = true
	case !p.paragraphDone:
		p.comment = append(p.comment, c)
	}
}

func (p *groupParser) addOperation(name string) {
	if p.current < 0 {
		p.groups = append(p.groups, operationGroup{Title: groupTitle(p.comment)})
		p.current = len(p.groups) - 1
	}

	p.groups[p.current].Operations = append(p.groups[p.current].Operations, name)
}

// parseOperationGroups groups the "operation" lines of the allowlist by the comment block that
// precedes them. A block that holds only request and response lines yields no group.
func parseOperationGroups(r io.Reader) ([]operationGroup, error) {
	p := &groupParser{current: -1}
	sc := bufio.NewScanner(r)

	for line := 1; sc.Scan(); line++ {
		text := strings.TrimSpace(sc.Text())

		if strings.HasPrefix(text, "#") {
			p.addComment(text)

			continue
		}

		p.inBlock = false

		if i := strings.Index(text, "#"); i >= 0 {
			text = text[:i]
		}

		fields := strings.Fields(text)

		switch {
		case len(fields) == 0:
			// A blank line ends the comment block: what follows has no title.
			p.comment, p.current = nil, -1
		case len(fields) != 2:
			return nil, fmt.Errorf("allowlist line %d: want \"<kind> <name>\", got %q", line, sc.Text())
		case fields[0] == kindOperation:
			p.addOperation(fields[1])
		}
	}

	if err := sc.Err(); err != nil {
		return nil, err
	}

	for i := range p.groups {
		sort.Strings(p.groups[i].Operations)
	}

	return p.groups, nil
}

// issueRef is an issue reference such as "(#253)" at the end of a title.
var issueRef = regexp.MustCompile(`\s*\(#\d+\)$`)

// groupTitle turns a comment block ("not emulated: tags") into a sentence fragment ("Tags").
func groupTitle(comment []string) string {
	title := strings.Join(comment, " ")

	for _, prefix := range []string{"not emulated:", "out of scope:"} {
		title = strings.TrimSpace(strings.TrimPrefix(title, prefix))
	}

	title = issueRef.ReplaceAllString(title, "")

	if title == "" {
		return "Other"
	}

	first, size := utf8.DecodeRuneInString(title)

	return string(unicode.ToUpper(first)) + title[size:]
}

// renderOperationGroups renders one bullet per group.
func renderOperationGroups(groups []operationGroup) string {
	var b strings.Builder

	for _, g := range groups {
		names := make([]string, len(g.Operations))
		for i, op := range g.Operations {
			names[i] = "`" + op + "`"
		}

		_, _ = fmt.Fprintf(&b, "- %s: %s\n", g.Title, strings.Join(names, ", "))
	}

	return b.String()
}

// docsSection returns the text between the markers of doc and the offsets that delimit it.
func docsSection(doc string) (current string, start, end int, err error) {
	begin := strings.Index(doc, docsBegin)
	stop := -1

	if begin >= 0 {
		if i := strings.Index(doc[begin+len(docsBegin):], docsEnd); i >= 0 {
			stop = begin + len(docsBegin) + i
		}
	}

	if stop < 0 {
		return "", 0, 0, fmt.Errorf("the generated section markers are missing: want %q and %q", docsBegin, docsEnd)
	}

	start = begin + len(docsBegin)

	switch rest := doc[start:]; {
	case strings.HasPrefix(rest, "\r\n"):
		start += 2
	case strings.HasPrefix(rest, "\n"):
		start++
	}

	if start > stop {
		start = stop
	}

	return doc[start:stop], start, stop, nil
}

// checkDocs fails when the generated section of doc differs from the allowlist's operations.
func checkDocs(doc string, groups []operationGroup) error {
	current, _, _, err := docsSection(doc)
	if err != nil {
		return err
	}

	if strings.ReplaceAll(current, "\r\n", "\n") != renderOperationGroups(groups) {
		return fmt.Errorf("the unsupported operations in the docs are out of date: " +
			"run go run ./tools/parity-surface -write-docs")
	}

	return nil
}

// replaceDocs returns doc with its generated section rebuilt from groups.
func replaceDocs(doc string, groups []operationGroup) (string, error) {
	_, start, end, err := docsSection(doc)
	if err != nil {
		return "", err
	}

	section := renderOperationGroups(groups)
	if start > 0 && doc[start-1] != '\n' {
		// The BEGIN marker is not followed by a newline: the section needs its own line.
		section = "\n" + section
	}

	if strings.Contains(doc[:start], "\r\n") {
		section = strings.ReplaceAll(section, "\n", "\r\n")
	}

	return doc[:start] + section + doc[end:], nil
}
