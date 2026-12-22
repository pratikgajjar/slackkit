// Package mrkdwn lays out Slack messages: mrkdwn text as Block Kit blocks
// (sections of a length Slack accepts, a pipe table as a table block, a
// checklist as a plan block), mrkdwn as the rich_text block a composer holds, and
// Slack's <…> entities parsed and rewritten.
package mrkdwn

import (
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Slack draws at most one table per message, of at most 100 rows and 20 columns.
const (
	maxTableRows = 100
	maxTableCols = 20
)

// Blocks lays text out as Slack blocks: mrkdwn sections of at most 3000
// characters, its first markdown pipe table as a table block (the only form
// Slack draws as a table), and its first plan (a title line over two or more
// "[x] step" lines) as a plan block. settle draws a plan with a step still
// waiting or working as a plain list instead: Slack animates such a plan
// until the message is edited again. Slack takes at most 50 blocks; the
// caller checks.
func Blocks(text string, settle bool) []any {
	out := []any{}
	tabled := false // Slack draws one table: a later one stays text
	lay := func(part string) {
		if tabled {
			out = append(out, Sections(part)...)
			return
		}
		before, table, after := cutTable(part)
		out = append(out, Sections(before)...)
		if table != nil {
			out = append(out, table)
			tabled = true
		}
		out = append(out, Sections(after)...)
	}
	before, plan, after := cutPlan(text)
	lay(before)
	switch {
	case settle && live(plan):
		out = append(out, Sections(stillList(text, before, after))...)
	case plan != nil:
		out = append(out, plan)
	}
	lay(after)
	return out
}

// maxSection is the most text Slack accepts in one section block.
const maxSection = 3000

// LivePlan reports whether a post draws a plan that Slack shows as still
// working: one with a step waiting ([ ]) or working ([>]).
func LivePlan(text string) bool {
	_, plan, _ := cutPlan(text)
	return live(plan)
}

func live(plan map[string]any) bool {
	if plan == nil {
		return false
	}
	for _, t := range plan["tasks"].([]any) {
		if st := t.(map[string]any)["status"]; st == "pending" || st == "in_progress" {
			return true
		}
	}
	return false
}

// stillList is a plan's own lines (body between before and after) as still
// mrkdwn: the title in bold, each step's mark one that does not move.
func stillList(body, before, after string) string {
	part := strings.TrimSuffix(strings.TrimPrefix(body, before), after)
	mark := map[string]string{"x": "✓", "!": "✗", ">": "◦", "&gt;": "◦", " ": "◦"}
	lines := []string{}
	for _, l := range strings.Split(strings.Trim(part, "\n"), "\n") {
		if m := planStep.FindStringSubmatch(l); m != nil {
			l = mark[m[1]] + " " + m[2]
		} else if t := strings.TrimSpace(l); t != "" && len(lines) == 0 {
			l = "*" + strings.Trim(t, "*") + "*"
		}
		lines = append(lines, l)
	}
	return strings.Join(lines, "\n")
}

// Sections is text as mrkdwn section blocks of at most 3000 characters,
// cut on paragraph boundaries.
func Sections(text string) []any {
	out := []any{}
	if strings.TrimSpace(text) == "" {
		return out
	}
	for _, part := range Split(strings.TrimSpace(text), maxSection) {
		out = append(out, map[string]any{"type": "section", "text": map[string]any{"type": "mrkdwn", "text": part}})
	}
	return out
}

// planStep is one line of a plan: [x] done, [>] working, [ ] to do, [!]
// failed, then the step.
var planStep = regexp.MustCompile(`^\s*\[( |x|>|&gt;|!)\]\s+(\S.*)$`)

var planStatus = map[string]string{"x": "complete", ">": "in_progress", "&gt;": "in_progress", " ": "pending", "!": "error"}

// Slack's plan block holds at most this many steps.
const maxPlanSteps = 50

// cutPlan finds the first plan in text: a title line, then two or more step
// lines (planStep). Slack draws it as a plan block: the title over a list of
// steps, each with its state's mark, and what follows a step's first ": "
// as that step's result. Steps inside a code fence stay text.
func cutPlan(text string) (string, map[string]any, string) {
	lines := strings.Split(text, "\n")
	var code fence
	for i := 1; i+1 < len(lines); i++ {
		title := strings.TrimSpace(lines[i-1])
		if ch, _, _ := fenceMarker(title); code.holds(lines[i-1]) || ch != 0 || title == "" || planStep.MatchString(title) || !planStep.MatchString(lines[i]) || !planStep.MatchString(lines[i+1]) {
			continue
		}
		end := i
		tasks := []any{}
		for ; end < len(lines) && planStep.MatchString(lines[end]); end++ {
			m := planStep.FindStringSubmatch(lines[end])
			name, result, _ := strings.Cut(m[2], ": ")
			task := map[string]any{"task_id": "s" + strconv.Itoa(len(tasks)+1), "title": plainText(name), "status": planStatus[m[1]]}
			if result = strings.TrimSpace(result); result != "" {
				task["output"] = RichText(result)[0]
			}
			tasks = append(tasks, task)
		}
		if len(tasks) > maxPlanSteps {
			return text, nil, ""
		}
		plan := map[string]any{"type": "plan", "title": plainText(title), "tasks": tasks}
		return strings.Join(lines[:i-1], "\n"), plan, strings.Join(lines[end:], "\n")
	}
	return text, nil, ""
}

// slackLink is a Slack link entity; a reader sees its label, not its address.
var slackLink = regexp.MustCompile(`<https?://[^|<>\s]+\|([^<>]+)>`)

// plainText is mrkdwn as a plain-text field shows it: links as their labels,
// no emphasis marks.
func plainText(s string) string {
	s = slackLink.ReplaceAllString(s, "$1")
	return strings.Trim(strings.TrimSpace(s), "*_~")
}

// ProseLen is how long a message reads: its characters without the one pipe
// table Slack draws as a table, which is structure, not prose, and with each
// link counted as the label a reader sees.
func ProseLen(text string) int {
	text = slackLink.ReplaceAllString(text, "$1")
	before, table, after := cutTable(text)
	if table == nil {
		return utf8.RuneCountInString(strings.TrimSpace(text))
	}
	return utf8.RuneCountInString(strings.TrimSpace(before + "\n" + after))
}

// TableLink returns the first cell of the pipe table Slack draws that holds a
// link, or "". Cells are raw text, so Slack shows a link there as its markup,
// which nobody can click.
func TableLink(text string) string {
	_, table, _ := cutTable(text)
	if table == nil {
		return ""
	}
	for _, row := range table["rows"].([]any) {
		for _, c := range row.([]any) {
			if cell := c.(map[string]any)["text"].(string); strings.Contains(cell, "http://") || strings.Contains(cell, "https://") {
				return cell
			}
		}
	}
	return ""
}

var tableRule = regexp.MustCompile(`^\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?$`)

// cutTable finds the first markdown pipe table in text (a header row, a
// |---| rule, then rows) and returns the text around it and the table as a
// Slack table block. A table Slack cannot draw stays in the text.
func cutTable(text string) (string, map[string]any, string) {
	lines := strings.Split(text, "\n")
	var code fence
	for i := 0; i+1 < len(lines); i++ {
		if code.holds(lines[i]) {
			continue
		}
		if rule := strings.TrimSpace(lines[i+1]); !isRow(lines[i]) || !strings.Contains(rule, "|") || !tableRule.MatchString(rule) {
			continue
		}
		end := i + 2
		for end < len(lines) && isRow(lines[end]) {
			end++
		}
		rows := [][]string{cells(lines[i])}
		for _, l := range lines[i+2 : end] {
			rows = append(rows, cells(l))
		}
		width := 0
		for _, r := range rows {
			width = max(width, len(r))
		}
		if len(rows) > maxTableRows || width > maxTableCols {
			return text, nil, ""
		}
		grid := make([]any, 0, len(rows))
		for _, r := range rows {
			row := make([]any, 0, width)
			for c := range width {
				cell := " "
				if c < len(r) && r[c] != "" {
					cell = r[c]
				}
				row = append(row, map[string]any{"type": "raw_text", "text": cell})
			}
			grid = append(grid, row)
		}
		return strings.Join(lines[:i], "\n"), map[string]any{"type": "table", "rows": grid}, strings.Join(lines[end:], "\n")
	}
	return text, nil, ""
}

// fence is the code fence open at a line, its zero value none.
type fence struct {
	char byte
	len  int
}

// holds reads the next line and reports whether it is part of a fenced code
// block, its opening and closing lines included. As RichText reads them, code
// may start on the opening line, and the next run of the fence's character at
// least as long closes it, whatever follows; on the same line, it opened none.
func (f *fence) holds(line string) bool {
	ch, n, rest := fenceMarker(line)
	switch {
	case f.char == 0:
		if ch == 0 || strings.Contains(rest, strings.Repeat(string(ch), n)) {
			return false
		}
		*f = fence{ch, n}
	case strings.Contains(line, strings.Repeat(string(f.char), f.len)):
		*f = fence{}
	}
	return true
}

func fenceMarker(line string) (byte, int, string) {
	s := strings.TrimLeft(line, " \t")
	if len(s) < 3 || (s[0] != '`' && s[0] != '~') {
		return 0, 0, ""
	}
	ch := s[0]
	n := 0
	for n < len(s) && s[n] == ch {
		n++
	}
	if n < 3 {
		return 0, 0, ""
	}
	return ch, n, s[n:]
}

func isRow(line string) bool {
	l := strings.TrimSpace(line)
	if !strings.HasPrefix(l, "|") {
		return false
	}
	row, pipes := splitCells(l)
	return pipes >= 2 && len(row) >= 1
}

func cells(line string) []string {
	row, _ := splitCells(strings.TrimSpace(line))
	return row
}

// splitCells splits a trimmed pipe-table row on unescaped '|' outside <...>
// angle brackets and `...` backtick spans, unescaping '\|' to '|'.
func splitCells(l string) ([]string, int) {
	var parts []string
	var cur strings.Builder
	pipes := 0
	codeTicks := 0
	inAngle := false
	firstWasPipe := strings.HasPrefix(l, "|")
	lastWasPipe := false

	for i := 0; i < len(l); {
		if codeTicks > 0 {
			if l[i] == '`' {
				j := i
				for j < len(l) && l[j] == '`' {
					j++
				}
				cur.WriteString(l[i:j])
				if j-i == codeTicks {
					codeTicks = 0
				}
				i = j
				continue
			}
			cur.WriteByte(l[i])
			i++
			continue
		}
		if inAngle {
			cur.WriteByte(l[i])
			if l[i] == '>' {
				inAngle = false
			}
			i++
			continue
		}
		switch l[i] {
		case '\\':
			if i+1 < len(l) && l[i+1] == '|' {
				cur.WriteByte('|')
				i += 2
				continue
			}
			cur.WriteByte('\\')
			i++
		case '`':
			j := i
			for j < len(l) && l[j] == '`' {
				j++
			}
			n := j - i
			cur.WriteString(l[i:j])
			if hasClosingTicks(l[j:], n) {
				codeTicks = n
			}
			i = j
		case '<':
			if j := strings.IndexAny(l[i+1:], "<>"); j >= 0 && l[i+1+j] == '>' && l[i+1] != ' ' && l[i+1] != '\t' {
				inAngle = true
			}
			cur.WriteByte('<')
			i++
		case '|':
			pipes++
			if i > 0 && i == len(l)-1 {
				lastWasPipe = true
			}
			parts = append(parts, strings.TrimSpace(cur.String()))
			cur.Reset()
			i++
		default:
			cur.WriteByte(l[i])
			i++
		}
	}
	parts = append(parts, strings.TrimSpace(cur.String()))
	if firstWasPipe && len(parts) > 0 {
		parts = parts[1:]
	}
	if lastWasPipe && len(parts) > 0 {
		parts = parts[:len(parts)-1]
	}
	return parts, pipes
}

func hasClosingTicks(s string, n int) bool {
	for i := 0; i < len(s); {
		if s[i] != '`' {
			i++
			continue
		}
		j := i
		for j < len(s) && s[j] == '`' {
			j++
		}
		if j-i == n {
			return true
		}
		i = j
	}
	return false
}

// Split cuts a long message on paragraph boundaries; Slack refuses one
// over about 4000 characters.
func Split(text string, max int) []string {
	parts := []string{}
	cur := ""
	for _, block := range Paragraphs(text) {
		pieces := []string{block}
		if utf8.RuneCountInString(block) > max {
			pieces = chunks(block, max)
		}
		for _, piece := range pieces {
			if cur != "" && utf8.RuneCountInString(cur)+utf8.RuneCountInString(piece)+2 > max {
				parts = append(parts, cur)
				cur = piece
			} else if cur != "" {
				cur = cur + "\n\n" + piece
			} else {
				cur = piece
			}
		}
	}
	if cur != "" {
		parts = append(parts, cur)
	}
	return parts
}

// chunks cuts s into pieces of at most n characters.
func chunks(s string, n int) []string {
	runes := []rune(s)
	out := []string{}
	for i := 0; i < len(runes); i += n {
		out = append(out, string(runes[i:min(i+n, len(runes))]))
	}
	return out
}
