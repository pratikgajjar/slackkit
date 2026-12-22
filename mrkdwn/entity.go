package mrkdwn

import (
	"strings"
	"unicode"
)

// Kind is what an Entity names.
type Kind int

// The kinds of Entity: <@U…>, <#C…>, <!subteam^S…>, <!here> and the like,
// and <https://…|label>.
const (
	User Kind = iota + 1
	Channel
	Subteam
	Broadcast
	Link
)

// IsID reports s as a Slack id: one of the given leading letters, then
// uppercase letters and digits.
func IsID(s, leads string) bool {
	if len(s) < 2 || !strings.ContainsRune(leads, rune(s[0])) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !isUpperAlnum(s[i]) {
			return false
		}
	}
	return true
}

// Entity is one <…> token of Slack markup.
type Entity struct {
	Kind     Kind
	ID       string // user, channel or subteam id; the word for a broadcast
	URL      string
	Label    string
	HasLabel bool
}

// ParseEntity reads the text between < and >. Only well-formed tokens count;
// anything else is literal text, as Slack renders it.
func ParseEntity(body string) (Entity, bool) {
	head, label, hasLabel := strings.Cut(body, "|")
	switch {
	case strings.HasPrefix(head, "@"):
		if hasLabel || !IsID(head[1:], "UW") {
			return Entity{}, false
		}
		return Entity{Kind: User, ID: head[1:]}, true
	case strings.HasPrefix(head, "#"):
		if !IsID(head[1:], "CGD") || hasLabel && label == "" {
			return Entity{}, false
		}
		return Entity{Kind: Channel, ID: head[1:], Label: label, HasLabel: hasLabel}, true
	case strings.HasPrefix(head, "!subteam^"):
		id := head[len("!subteam^"):]
		if id == "" || !allUpperAlnum(id) || hasLabel && label == "" {
			return Entity{}, false
		}
		return Entity{Kind: Subteam, ID: id, Label: label, HasLabel: hasLabel}, true
	case head == "!here" || head == "!channel" || head == "!everyone":
		return Entity{Kind: Broadcast, ID: head[1:]}, true
	case strings.HasPrefix(head, "http://") || strings.HasPrefix(head, "https://"):
		if stripScheme(head) == "" || hasSpace(head) {
			return Entity{}, false
		}
		return Entity{Kind: Link, URL: head, Label: label, HasLabel: hasLabel}, true
	}
	return Entity{}, false
}

func allUpperAlnum(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isUpperAlnum(s[i]) {
			return false
		}
	}
	return true
}

// MapEntities rewrites each well-formed entity in t with f, leaving the rest
// of the text as it is. f returns the replacement and whether to replace.
func MapEntities(t string, f func(raw string, e Entity) (string, bool)) string {
	return rewritePairs(t, '<', '>', func(raw, inside string) (string, bool) {
		if e, ok := ParseEntity(inside); ok {
			return f(raw, e)
		}
		return "", false
	})
}

// Entities lists the well-formed entities in t, in order.
func Entities(t string) []Entity {
	out := []Entity{}
	MapEntities(t, func(_ string, e Entity) (string, bool) {
		out = append(out, e)
		return "", false
	})
	return out
}

// LabelledLinks rewrites <url|label> links, the lenient way Slack's block
// text writes them: any scheme-led target, with a label.
func LabelledLinks(t string, f func(raw, url, label string) string) string {
	return rewritePairs(t, '<', '>', func(raw, inside string) (string, bool) {
		url, label, ok := strings.Cut(inside, "|")
		if ok && (strings.HasPrefix(url, "http:") || strings.HasPrefix(url, "https:")) {
			return f(raw, url, label), true
		}
		return "", false
	})
}

func isShortcode(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || isDigit(c) || c == '_' || c == '+' || c == '-') {
			return false
		}
	}
	return true
}

// rewritePairs replaces accepted open…close pairs. On rejection only the
// opening byte is consumed, so a nested token can still be found.
func rewritePairs(t string, open, close byte, f func(raw, inside string) (string, bool)) string {
	var b strings.Builder
	i := 0
	for i < len(t) {
		start := strings.IndexByte(t[i:], open)
		if start < 0 {
			break
		}
		start += i
		end := strings.IndexByte(t[start+1:], close)
		if end < 0 {
			break
		}
		end += start + 1
		b.WriteString(t[i:start])
		if out, ok := f(t[start:end+1], t[start+1:end]); ok {
			b.WriteString(out)
			i = end + 1
		} else {
			b.WriteByte(open)
			i = start + 1
		}
	}
	b.WriteString(t[i:])
	return b.String()
}

// DropShortcodes replaces :emoji_names: with a space.
func DropShortcodes(t string) string {
	return rewritePairs(t, ':', ':', func(_, in string) (string, bool) { return " ", isShortcode(in) })
}

func emphasisInside(s string) bool { return s != "" && !strings.ContainsRune(s, '\n') }

// Unbold drops *emphasis* markers, keeping the words.
func Unbold(t string) string {
	return rewritePairs(t, '*', '*', func(_, in string) (string, bool) { return in, emphasisInside(in) })
}

// FieldLabel turns a Block Kit field's "*Label*\nvalue" into "Label: value".
func FieldLabel(t string) string {
	if !strings.HasPrefix(t, "*") {
		return t
	}
	close := strings.IndexByte(t[1:], '*')
	if close < 0 {
		return t
	}
	label := t[1 : close+1]
	rest, ok := strings.CutPrefix(t[close+2:], "\n")
	if !ok || !emphasisInside(label) {
		return t
	}
	return label + ": " + rest
}

// Tidy removes trailing spaces on each line, runs of blank lines and trailing
// whitespace: formatting accidents, not content.
func Tidy(t string) string {
	lines := strings.Split(t, "\n")
	for i, l := range lines {
		lines[i] = strings.TrimRight(l, " \t")
	}
	t = strings.Join(lines, "\n")
	for strings.Contains(t, "\n\n\n") {
		t = strings.ReplaceAll(t, "\n\n\n", "\n\n")
	}
	return strings.TrimRightFunc(t, unicode.IsSpace)
}

// Paragraphs splits on runs of two or more newlines.
func Paragraphs(t string) []string {
	out := []string{}
	for {
		i := strings.Index(t, "\n\n")
		if i < 0 {
			return append(out, t)
		}
		out = append(out, t[:i])
		t = strings.TrimLeft(t[i:], "\n")
	}
}

func isUpperAlnum(c byte) bool { return c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' }
func isDigit(c byte) bool      { return c >= '0' && c <= '9' }

func hasSpace(s string) bool { return strings.IndexFunc(s, unicode.IsSpace) >= 0 }

// stripScheme drops a leading http:// or https://.
func stripScheme(u string) string {
	if rest, ok := strings.CutPrefix(u, "https://"); ok {
		return rest
	}
	rest, _ := strings.CutPrefix(u, "http://")
	return rest
}
