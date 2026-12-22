package mrkdwn

import (
	"strings"
)

// RichText turns Slack mrkdwn into the one rich_text block a Slack composer
// holds: paragraphs, ```code```, > quotes, - and 1. lists (two spaces per
// level), *bold*, _italic_, ~strike~, `code`, <@U…>, <#C…>, <!here>,
// <url|label>, bare links and :emoji:. A typed @name stays text: turn it
// into <@U…> first. Slack shows a draft holding this block as typed.
func RichText(text string) []any {
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	elems := []any{}
	para := []string{}
	flush := func() {
		body := strings.Trim(strings.Join(para, "\n"), "\n")
		para = para[:0]
		if strings.TrimSpace(body) != "" {
			elems = append(elems, obj("rich_text_section", inline(body, textStyle{})))
		}
	}
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		trimmed := strings.TrimLeft(line, " \t")
		switch {
		case strings.HasPrefix(trimmed, "```"):
			flush()
			rest, tail := trimmed[3:], ""
			code := []string{}
			if end := strings.Index(rest, "```"); end >= 0 {
				code = append(code, rest[:end])
				tail = rest[end+3:]
			} else {
				if rest != "" {
					code = append(code, rest)
				}
				for i++; i < len(lines); i++ {
					if end := strings.Index(lines[i], "```"); end >= 0 {
						if head := lines[i][:end]; head != "" {
							code = append(code, head)
						}
						tail = lines[i][end+3:]
						break
					}
					code = append(code, lines[i])
				}
			}
			body := unescape(strings.Join(code, "\n"))
			elems = append(elems, obj("rich_text_preformatted", []any{map[string]any{"type": "text", "text": body}}))
			if tail = strings.TrimSpace(tail); tail != "" {
				lines[i] = tail // read next, as a line of its own
				i--
			}
		case strings.HasPrefix(line, ">"):
			flush()
			quote := []string{}
			for ; i < len(lines) && strings.HasPrefix(lines[i], ">"); i++ {
				q := strings.TrimPrefix(lines[i], ">")
				quote = append(quote, strings.TrimPrefix(q, " "))
			}
			i--
			elems = append(elems, obj("rich_text_quote", inline(strings.Join(quote, "\n"), textStyle{})))
		default:
			if _, _, _, ok := listItem(line); !ok {
				para = append(para, line)
				continue
			}
			flush()
			var list map[string]any
			for ; i < len(lines); i++ {
				style, indent, item, ok := listItem(lines[i])
				if !ok {
					break
				}
				if list == nil || list["style"] != style || list["indent"] != indent {
					list = map[string]any{"type": "rich_text_list", "style": style, "indent": indent, "elements": []any{}}
					elems = append(elems, list)
				}
				list["elements"] = append(list["elements"].([]any), obj("rich_text_section", inline(item, textStyle{})))
			}
			i--
		}
	}
	flush()
	return []any{map[string]any{"type": "rich_text", "elements": elems}}
}

func obj(kind string, elements []any) map[string]any {
	return map[string]any{"type": kind, "elements": elements}
}

// listItem reads "- x", "* x", "• x" or "1. x" / "1) x", indented two spaces
// (or a tab) per level.
func listItem(line string) (style string, indent int, item string, ok bool) {
	spaces := 0
	for _, c := range line {
		if c == ' ' {
			spaces++
		} else if c == '\t' {
			spaces += 2
		} else {
			break
		}
	}
	rest := strings.TrimLeft(line, " \t")
	indent = min(spaces/2, 6)
	for _, bullet := range []string{"- ", "* ", "• "} {
		if strings.HasPrefix(rest, bullet) {
			return "bullet", indent, rest[len(bullet):], true
		}
	}
	n := 0
	for n < len(rest) && isDigit(rest[n]) {
		n++
	}
	if n > 0 && n < 4 && n+1 < len(rest) && (rest[n] == '.' || rest[n] == ')') && rest[n+1] == ' ' {
		return "ordered", indent, rest[n+2:], true
	}
	return "", 0, "", false
}

type textStyle struct{ bold, italic, strike, code bool }

func (st textStyle) apply(el map[string]any) map[string]any {
	style := map[string]any{}
	if st.bold {
		style["bold"] = true
	}
	if st.italic {
		style["italic"] = true
	}
	if st.strike {
		style["strike"] = true
	}
	if st.code {
		style["code"] = true
	}
	if len(style) > 0 {
		el["style"] = style
	}
	return el
}

func isWordByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || isDigit(c) || c >= 0x80
}

// emphasisEnd is the closing marker of an emphasis that opens at s[i], or -1.
// It opens after a non-word character and closes before one, on one line,
// with no space just inside: snake_case and 2*3*4 stay text.
func emphasisEnd(s string, i int) int {
	mark := s[i]
	if i > 0 && isWordByte(s[i-1]) || i+1 >= len(s) || s[i+1] == ' ' || s[i+1] == mark {
		return -1
	}
	for j := i + 2; j < len(s); j++ {
		if s[j] == '\n' {
			return -1
		}
		if s[j] == mark && s[j-1] != ' ' && (j+1 == len(s) || !isWordByte(s[j+1])) {
			return j
		}
	}
	return -1
}

// inline turns one paragraph of mrkdwn into rich_text elements.
func inline(s string, st textStyle) []any {
	out := []any{}
	var buf strings.Builder
	emit := func(el map[string]any) {
		if buf.Len() > 0 {
			out = append(out, st.apply(map[string]any{"type": "text", "text": unescape(buf.String())}))
			buf.Reset()
		}
		if el != nil {
			out = append(out, el)
		}
	}
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case c == '`':
			if end := strings.IndexByte(s[i+1:], '`'); end > 0 {
				emit(nil)
				code := st
				code.code = true
				out = append(out, code.apply(map[string]any{"type": "text", "text": unescape(s[i+1 : i+1+end])}))
				i += end + 2
				continue
			}
		case c == '<':
			if end := strings.IndexByte(s[i+1:], '>'); end > 0 {
				if el := entityElement(s[i+1:i+1+end], st); el != nil {
					emit(el)
					i += end + 2
					continue
				}
			}
		case c == ':':
			if end := strings.IndexByte(s[i+1:], ':'); end > 0 && end <= 64 {
				name := s[i+1 : i+1+end]
				if isShortcode(name) && strings.ContainsAny(name, "abcdefghijklmnopqrstuvwxyz") && (i == 0 || !isWordByte(s[i-1])) {
					emit(map[string]any{"type": "emoji", "name": name})
					i += end + 2
					continue
				}
			}
		case c == 'h' && (i == 0 || !isWordByte(s[i-1])) && (strings.HasPrefix(s[i:], "https://") || strings.HasPrefix(s[i:], "http://")):
			end := i
			for end < len(s) && s[end] != ' ' && s[end] != '\n' && s[end] != '\t' && s[end] != '<' && s[end] != '>' {
				end++
			}
			for end > i && strings.IndexByte(".,;:!?)'\"", s[end-1]) >= 0 {
				end--
			}
			emit(st.apply(map[string]any{"type": "link", "url": s[i:end]}))
			i = end
			continue
		case c == '*' || c == '_' || c == '~':
			if end := emphasisEnd(s, i); end > 0 {
				emit(nil)
				next := st
				switch c {
				case '*':
					next.bold = true
				case '_':
					next.italic = true
				case '~':
					next.strike = true
				}
				out = append(out, inline(s[i+1:end], next)...)
				i = end + 1
				continue
			}
		}
		buf.WriteByte(c)
		i++
	}
	emit(nil)
	return out
}

// entityElement is the rich_text element for one <…> token, or nil when the
// token is not well formed.
func entityElement(body string, st textStyle) map[string]any {
	e, ok := ParseEntity(body)
	if !ok {
		return nil
	}
	switch e.Kind {
	case User:
		return map[string]any{"type": "user", "user_id": e.ID}
	case Channel:
		return map[string]any{"type": "channel", "channel_id": e.ID}
	case Subteam:
		return map[string]any{"type": "usergroup", "usergroup_id": e.ID}
	case Broadcast:
		return map[string]any{"type": "broadcast", "range": e.ID}
	case Link:
		el := map[string]any{"type": "link", "url": e.URL}
		if e.HasLabel && e.Label != "" {
			el["text"] = unescape(e.Label)
		}
		return st.apply(el)
	}
	return nil
}

func unescape(s string) string {
	return strings.NewReplacer("&lt;", "<", "&gt;", ">", "&amp;", "&").Replace(s)
}
