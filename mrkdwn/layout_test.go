package mrkdwn

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestTableLinkFindsALinkOnlyInsideTheDrawnTable(t *testing.T) {
	for in, want := range map[string]string{
		"| PR | Note |\n|---|---|\n| <https://example.com|PR #1> | x |":                "<https://example.com|PR #1>",
		"| PR | Note |\n|---|---|\n| 1. PR #1 | x |\n\n1. <https://example.com|PR #1>": "",
		"See <https://example.com|PR #1>":                                              "",
		"```\n| a | b |\n|---|---|\n| https://x.y | c |\n```":                          "",
	} {
		if got := TableLink(in); got != want {
			t.Errorf("TableLink(%q) = %q, want %q", in, got, want)
		}
	}
}

// Blocks draws the first table and the first plan as their own blocks, the
// rest as sections; settle stills a plan with a step still to do.
func TestBlocksDrawsATableAndAPlan(t *testing.T) {
	text := "Status\n[x] build: green\n[ ] ship\n\n| a | b |\n|---|---|\n| 1 | 2 |\n\nend"
	types := func(blocks []any) string {
		var out []string
		for _, b := range blocks {
			out = append(out, b.(map[string]any)["type"].(string))
		}
		return strings.Join(out, ",")
	}
	if got := types(Blocks(text, false)); got != "plan,table,section" {
		t.Fatalf("Blocks = %s", got)
	}
	if got := types(Blocks(text, true)); got != "section,table,section" || !LivePlan(text) {
		t.Fatalf("settled Blocks = %s", got)
	}
	raw, _ := json.Marshal(Blocks(text, false)[0])
	if !strings.Contains(string(raw), `"status":"complete"`) || !strings.Contains(string(raw), `"status":"pending"`) {
		t.Fatalf("plan = %s", raw)
	}
	if n := ProseLen("see <https://example.com|docs>"); n != len("see docs") {
		t.Fatalf("ProseLen = %d", n)
	}
}

// Slack draws one table per message: a second one, after a plan, stays text.
func TestBlocksDrawsOneTable(t *testing.T) {
	table := "| a | b |\n|---|---|\n| 1 | 2 |"
	text := table + "\n\nPlan\n[x] one\n[ ] two\n\n" + table
	n := 0
	for _, b := range Blocks(text, false) {
		if b.(map[string]any)["type"] == "table" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d table blocks, want 1", n)
	}
}

// Entities reads only well-formed tokens; MapEntities rewrites them in place.
func TestEntities(t *testing.T) {
	got := Entities("hi <@UALICE> in <#CGENERAL|general>, <!here>, <https://x.io|docs> and <not one>")
	if len(got) != 4 || got[0].Kind != User || got[0].ID != "UALICE" || got[1].Label != "general" || got[2].Kind != Broadcast || got[3].URL != "https://x.io" {
		t.Fatalf("Entities = %+v", got)
	}
	out := MapEntities("<@UALICE> <https://x.io|docs>", func(_ string, e Entity) (string, bool) {
		return "@" + strings.ToLower(e.ID), e.Kind == User
	})
	if out != "@ualice <https://x.io|docs>" {
		t.Fatalf("MapEntities = %q", out)
	}
}

// A plan is found past a one-line fence, and never inside an open one: a ~~~
// line, or a shorter run of backticks, does not close a ``` block. As in
// RichText, code may start on the opening line and text may follow the close.
func TestPlanAndFences(t *testing.T) {
	plan := "Plan\n[x] a\n[ ] b"
	for in, want := range map[string]string{
		"```echo `date`\n" + plan + "\n```":   "section",
		"```echo `date`\nmake\n```\n" + plan:  "section,plan",
		"```\nmake\n``` then\n" + plan:        "section,plan",
		"Run it\n```make```\n" + plan:         "section,plan",
		"```\nmake\n```\n" + plan:             "section,plan",
		"```\n~~~\n" + plan + "\n```":         "section",
		"````\n```\n" + plan + "\n````":       "section",
		"~~~\n```\n" + plan + "\n```\n~~~":    "section",
		"```go\n" + plan + "\n```\n\n" + plan: "section,plan",
	} {
		var types []string
		for _, b := range Blocks(in, false) {
			types = append(types, b.(map[string]any)["type"].(string))
		}
		if got := strings.Join(types, ","); got != want {
			t.Errorf("%q: %s, want %s", in, got, want)
		}
	}
}

// Tables follow the same fences.
func TestTableAndFences(t *testing.T) {
	table := "| a | b |\n|---|---|\n| 1 | 2 |"
	for in, want := range map[string]bool{
		"```echo `date`\n" + table + "\n```": false,
		"```\nmake\n``` then\n" + table:      true,
		"```make```\n" + table:               true,
		"~~~\n" + table + "\n~~~":            false,
	} {
		if _, got, _ := cutTable(in); (got != nil) != want {
			t.Errorf("%q: table drawn %v, want %v", in, got != nil, want)
		}
	}
}
