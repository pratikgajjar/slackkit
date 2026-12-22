package mrkdwn

import (
	"encoding/json"
	"strings"
	"testing"
)

// RichText is a parser: mrkdwn in, the composer's rich_text block out.
func TestRichText(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"hi <@U1> see <https://x.io|docs> :tada:",
			`[{"elements":[{"elements":[{"text":"hi ","type":"text"},{"type":"user","user_id":"U1"},{"text":" see ","type":"text"},{"text":"docs","type":"link","url":"https://x.io"},{"text":" ","type":"text"},{"name":"tada","type":"emoji"}],"type":"rich_text_section"}],"type":"rich_text"}]`},
		{"*bold* _it_ snake_case_name `a*b` at 10:30:45",
			`[{"elements":[{"elements":[{"style":{"bold":true},"text":"bold","type":"text"},{"text":" ","type":"text"},{"style":{"italic":true},"text":"it","type":"text"},{"text":" snake_case_name ","type":"text"},{"style":{"code":true},"text":"a*b","type":"text"},{"text":" at 10:30:45","type":"text"}],"type":"rich_text_section"}],"type":"rich_text"}]`},
		{"intro\n- one\n  - two\n1. three\n> quoted\n```\ncode *x*\n```\nsee https://a.b/c.",
			`[{"elements":[{"elements":[{"text":"intro","type":"text"}],"type":"rich_text_section"},{"elements":[{"elements":[{"text":"one","type":"text"}],"type":"rich_text_section"}],"indent":0,"style":"bullet","type":"rich_text_list"},{"elements":[{"elements":[{"text":"two","type":"text"}],"type":"rich_text_section"}],"indent":1,"style":"bullet","type":"rich_text_list"},{"elements":[{"elements":[{"text":"three","type":"text"}],"type":"rich_text_section"}],"indent":0,"style":"ordered","type":"rich_text_list"},{"elements":[{"text":"quoted","type":"text"}],"type":"rich_text_quote"},{"elements":[{"text":"code *x*","type":"text"}],"type":"rich_text_preformatted"},{"elements":[{"text":"see ","type":"text"},{"type":"link","url":"https://a.b/c"},{"text":".","type":"text"}],"type":"rich_text_section"}],"type":"rich_text"}]`},
	} {
		got, _ := json.Marshal(RichText(c.in))
		if string(got) != c.want {
			t.Errorf("%q\n got %s\nwant %s", c.in, got, c.want)
		}
	}
}

// What follows a closing fence on its line is kept.
func TestRichTextKeepsTextAfterAFence(t *testing.T) {
	for _, in := range []string{"```x``` and more", "```\nx\n``` and more"} {
		got, _ := json.Marshal(RichText(in))
		if !strings.Contains(string(got), `"text":"x"`) || !strings.Contains(string(got), "and more") {
			t.Errorf("%q gives %s", in, got)
		}
	}
	if got, want := RichText("```a```\n"), 1; len(got[0].(map[string]any)["elements"].([]any)) != want {
		t.Errorf("a fence alone gives %v", got)
	}
}
