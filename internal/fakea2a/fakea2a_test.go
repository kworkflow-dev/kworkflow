package fakea2a

import "testing"

func TestHarnessAcceptsOnlyWhatKagentsHarnessAccepts(t *testing.T) {
	ext := []string{hitlExtension}
	text := []map[string]any{{"text": "go"}}
	hitl := func(payload map[string]any) map[string]any { return map[string]any{hitlExtension: payload} }
	approval := func(approvals ...any) map[string]any {
		return hitl(map[string]any{"type": "tool_approval_response", "approvals": approvals})
	}
	answer := func(id string, answers ...any) map[string]any {
		return hitl(map[string]any{"type": "ask_user_response", "id": id, "answers": answers})
	}
	ask := AskUser("r1", "Which?", "A", "B")
	tool := ToolApproval("tool-1", "delete_file")
	twoTools := ToolApproval("tool-1", "delete_file")
	twoTools["tools"] = append(twoTools["tools"].([]map[string]any), map[string]any{"id": "tool-2"})
	for _, c := range []struct {
		name       string
		request    map[string]any
		parts      []map[string]any
		extensions []string
		metadata   map[string]any
		want       bool
	}{
		{"one text part", nil, text, nil, nil, true},
		{"two text parts", nil, append(text, map[string]any{"text": "data"}), nil, nil, false},
		{"empty text", nil, []map[string]any{{"text": ""}}, nil, nil, false},
		{"blank text", nil, []map[string]any{{"text": " \n\t"}}, nil, nil, false},
		{"no parts", nil, nil, nil, nil, false},
		{"an answer", ask, text, ext, answer("r1", map[string]any{"answer": []any{"A"}}), true},
		{"an answer without the extension", ask, text, nil, answer("r1", map[string]any{"answer": []any{"A"}}), false},
		{"an answer to another request", ask, text, ext, answer("r2", map[string]any{"answer": []any{"A"}}), false},
		{"two choices for a single-choice question", ask, text, ext, answer("r1", map[string]any{"answer": []any{"A", "B"}}), false},
		{"an approval", tool, text, ext, approval(map[string]any{"id": "tool-1", "approved": true}), true},
		{"a rejection with a reason", tool, text, ext, approval(map[string]any{"id": "tool-1", "approved": false, "rejection_reason": "no"}), true},
		{"an approval with a reason", tool, text, ext, approval(map[string]any{"id": "tool-1", "approved": true, "rejection_reason": "no"}), false},
		{"an approval of another tool", tool, text, ext, approval(map[string]any{"id": "tool-2", "approved": true}), false},
		{"an answer to a tool approval", tool, text, ext, answer("r1", map[string]any{"answer": []any{"A"}}), false},
		{"two tools at once", twoTools, text, ext, approval(map[string]any{"id": "tool-1", "approved": true}, map[string]any{"id": "tool-2", "approved": true}), false},
	} {
		if got := harnessAccepts(c.request, c.parts, c.extensions, c.metadata); got != c.want {
			t.Errorf("%s: accepted = %v, want %v", c.name, got, c.want)
		}
	}
}
