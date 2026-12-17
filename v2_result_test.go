package main

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestV2ParseCompactJSONPreservesWholeItem(t *testing.T) {
	input := "{\"id\":\"resp_1\",\"model\":\"model-a\",\"status\":\"completed\",\"output\":[{\"id\":\"cmp_1\",\"type\":\"compaction\",\"status\":\"completed\",\"encrypted_content\":\"opaque\",\"provider_extra\":{\"n\":7}}]}"
	got, err := parseCompactResult(strings.NewReader(input), "application/json; charset=utf-8", "model-a")
	if err != nil {
		t.Fatal(err)
	}
	want := "{\"id\":\"cmp_1\",\"type\":\"compaction\",\"status\":\"completed\",\"encrypted_content\":\"opaque\",\"provider_extra\":{\"n\":7}}"
	if string(got) != want {
		t.Fatalf("item was not preserved\n got: %s\nwant: %s", got, want)
	}
}

func TestV2ParseCompactJSONRequiresSingleValidSameModelItem(t *testing.T) {
	tests := []struct {
		name, body string
		want       error
	}{
		{"model mismatch", "{\"model\":\"model-b\",\"status\":\"completed\",\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\"x\"}]}", v2ErrCompactModelMismatch},
		{"failed", "{\"model\":\"model-a\",\"status\":\"failed\",\"error\":{\"message\":\"provider error\"},\"output\":[]}", v2ErrCompactFailed},
		{"incomplete", "{\"model\":\"model-a\",\"status\":\"incomplete\",\"output\":[]}", v2ErrCompactIncomplete},
		{"empty output", "{\"model\":\"model-a\",\"status\":\"completed\",\"output\":[]}", v2ErrCompactInvalid},
		{"multiple output", "{\"model\":\"model-a\",\"status\":\"completed\",\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\"x\"},{\"type\":\"compaction\",\"encrypted_content\":\"y\"}]}", v2ErrCompactInvalid},
		{"missing ciphertext", "{\"model\":\"model-a\",\"status\":\"completed\",\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\" \"}]}", v2ErrCompactInvalid},
		{"text output", "{\"model\":\"model-a\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"summary\"}]}]}", v2ErrCompactInvalid},
		{"tool output", "{\"model\":\"model-a\",\"status\":\"completed\",\"output\":[{\"type\":\"function_call\",\"call_id\":\"c1\",\"name\":\"run\"}]}", v2ErrCompactInvalid},
		{"malformed json", "{\"model\":", v2ErrCompactInvalid},
		{"trailing value", "{\"status\":\"completed\",\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\"x\"}]} {}", v2ErrCompactInvalid},
		{"unknown model is not inferred", "{\"model\":\"\",\"status\":\"completed\",\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\"x\"}]}", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseCompactResult(strings.NewReader(tt.body), "application/json", "model-a")
			if tt.want == nil {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestV2ParseCompactSSECompletedUsesDoneItemAndAllowsEmptyTerminalOutput(t *testing.T) {
	body := strings.Join([]string{
		"event: response.output_item.done",
		"data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"cmp_1\",\"type\":\"compaction\",\"status\":\"completed\",\"encrypted_content\":\"opaque\",\"unknown_field\":{\"x\":1}}}",
		"",
		"event: response.completed",
		"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"model\":\"model-a\",\"status\":\"completed\",\"output\":[]}}",
		"",
	}, "\n")
	got, err := parseCompactResult(strings.NewReader(body), "text/event-stream", "model-a")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(got), "\"encrypted_content\":\"opaque\"") ||
		!strings.Contains(string(got), "\"unknown_field\":{\"x\":1}") {
		t.Fatalf("full compaction item not retained: %s", got)
	}
}

func TestV2ParseCompactSSEAddedIsFallbackAndDoneWins(t *testing.T) {
	body := strings.Join([]string{
		"data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"id\":\"cmp_1\",\"type\":\"compaction\",\"status\":\"in_progress\",\"encrypted_content\":\"cipher\"}}",
		"",
		"data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"cmp_1\",\"type\":\"compaction\",\"status\":\"completed\",\"encrypted_content\":\"cipher\"}}",
		"",
		"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}",
		"",
	}, "\n")
	got, err := parseCompactResult(strings.NewReader(body), "text/event-stream; charset=utf-8", "model-a")
	if err != nil || !strings.Contains(string(got), "\"status\":\"completed\"") {
		t.Fatalf("done should override added = %s, %v", got, err)
	}

	addedOnly := strings.Join([]string{
		"data: {\"type\":\"response.output_item.added\",\"output_index\":1,\"item\":{\"type\":\"compaction_summary\",\"encrypted_content\":\"cipher2\"}}",
		"",
		"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}",
		"",
	}, "\n")
	got, err = parseCompactResult(strings.NewReader(addedOnly), "text/event-stream", "model-a")
	if err != nil || !strings.Contains(string(got), "cipher2") {
		t.Fatalf("added fallback = %s, %v", got, err)
	}
}

func TestV2ParseCompactSSETerminalOutputCanSupplyItem(t *testing.T) {
	body := "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\"terminal\"}]}}\n\n"
	got, err := parseCompactResult(strings.NewReader(body), "text/event-stream", "model-a")
	if err != nil || !strings.Contains(string(got), "terminal") {
		t.Fatalf("terminal output = %s, %v", got, err)
	}
}

func TestV2ParseCompactSSERejectsFailuresUnexpectedItemsAndConflicts(t *testing.T) {
	common := "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"cmp_1\",\"type\":\"compaction\",\"encrypted_content\":\"one\"}}\n\n"
	complete := "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}\n\n"
	tests := []struct {
		name, body string
		want       error
	}{
		{"failed event", "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"failure\"}}}\n\n", v2ErrCompactFailed},
		{"error event", "event: error\ndata: {\"error\":{\"message\":\"failure\"}}\n\n", v2ErrCompactFailed},
		{"incomplete event", "data: {\"type\":\"response.incomplete\"}\n\n", v2ErrCompactFailed},
		{"model mismatch", "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"model-b\",\"status\":\"completed\",\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\"x\"}]}}\n\n", v2ErrCompactModelMismatch},
		{"text event", "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hidden\"}\n\n", v2ErrCompactInvalid},
		{"tool item", "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"x\"}}\n\n", v2ErrCompactInvalid},
		{"conflicting ciphertext", common + "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"cmp_1\",\"type\":\"compaction\",\"encrypted_content\":\"two\"}}\n\n" + complete, v2ErrCompactInvalid},
		{"no terminal", common, v2ErrCompactIncomplete},
		{"missing ciphertext", "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"compaction\",\"encrypted_content\":\"\"}}\n\n" + complete, v2ErrCompactInvalid},
		{"multiple terminal items", "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\"x\"},{\"type\":\"compaction\",\"encrypted_content\":\"y\"}]}}\n\n", v2ErrCompactInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseCompactResult(strings.NewReader(tt.body), "text/event-stream", "model-a")
			if !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
		})
	}
}

type v2TerminalReader struct {
	data  []byte
	reads int
}

func (r *v2TerminalReader) Read(p []byte) (int, error) {
	r.reads++
	if r.reads > 1 {
		return 0, io.ErrClosedPipe
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func TestV2ParseCompactSSEStopsAtCompletedWithoutReadingMore(t *testing.T) {
	body := []byte("data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\"x\"}]}}\n\n")
	reader := &v2TerminalReader{data: body}
	if _, err := parseCompactResult(reader, "text/event-stream", "model-a"); err != nil {
		t.Fatal(err)
	}
	if reader.reads != 1 {
		t.Fatalf("read count = %d, terminal response should not wait for EOF", reader.reads)
	}
}

func TestV2ParseCompactResultEnforcesEightMiBLimit(t *testing.T) {
	data := bytes.Repeat([]byte(":\n"), v2CompactResultLimit/2+1)
	if _, err := parseCompactResult(bytes.NewReader(data), "text/event-stream", "model-a"); !errors.Is(err, v2ErrCompactTooLarge) {
		t.Fatalf("oversized SSE error = %v", err)
	}
	data = append([]byte("{\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\""), bytes.Repeat([]byte("x"), v2CompactResultLimit)...)
	data = append(data, []byte("\"}]}")...)
	if _, err := parseCompactResult(bytes.NewReader(data), "application/json", "model-a"); !errors.Is(err, v2ErrCompactTooLarge) {
		t.Fatalf("oversized JSON error = %v", err)
	}
}

func TestV2ParseCompactResultRejectsUnsupportedMediaTypeAndMissingModel(t *testing.T) {
	if _, err := parseCompactResult(strings.NewReader("{}"), "text/plain", "model-a"); !errors.Is(err, v2ErrCompactInvalid) {
		t.Fatalf("media type error = %v", err)
	}
	if _, err := parseCompactResult(strings.NewReader("{}"), "application/json", " "); !errors.Is(err, v2ErrCompactInvalid) {
		t.Fatalf("model error = %v", err)
	}
}
