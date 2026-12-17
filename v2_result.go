package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

const v2CompactResultLimit = 8 << 20

var (
	v2ErrCompactInvalid       = errors.New("invalid compact response")
	v2ErrCompactFailed        = errors.New("compact response failed")
	v2ErrCompactModelMismatch = errors.New("compact response model mismatch")
	v2ErrCompactTooLarge      = errors.New("compact response exceeds size limit")
	v2ErrCompactIncomplete    = errors.New("compact response did not complete")
)

type v2CompactResponse struct {
	Model  string            `json:"model"`
	Status string            `json:"status"`
	Output []json.RawMessage `json:"output"`
	Error  json.RawMessage   `json:"error"`
}

type v2CompactSSEEvent struct {
	Type        string             `json:"type"`
	Model       string             `json:"model"`
	Status      string             `json:"status"`
	Item        json.RawMessage    `json:"item"`
	OutputIndex *int               `json:"output_index"`
	Response    *v2CompactResponse `json:"response"`
	Error       json.RawMessage    `json:"error"`
}

type v2CompactItem struct {
	Type             string          `json:"type"`
	ID               string          `json:"id"`
	EncryptedContent string          `json:"encrypted_content"`
	Status           string          `json:"status"`
	Raw              json.RawMessage `json:"-"`
	Key              string          `json:"-"`
	Phase            string          `json:"-"`
	Index            *int            `json:"-"`
}

// parseCompactResult validates a provider's native remote-compaction response.
// body must be decompressed and is read only until a complete response is seen.
// The returned RawMessage is the complete compaction output item, including all
// provider fields and ciphertext. A missing response model is allowed because
// some compatible providers omit it, while the caller must still send the
// original requested model to the same provider.
func parseCompactResult(body io.Reader, contentType, model string) (json.RawMessage, error) {
	if body == nil || strings.TrimSpace(model) == "" {
		return nil, v2ErrCompactInvalid
	}
	mediaType := strings.ToLower(strings.TrimSpace(strings.SplitN(contentType, ";", 2)[0]))
	switch mediaType {
	case "application/json", "application/problem+json":
		return v2ParseCompactJSON(body, model)
	case "text/event-stream":
		return v2ParseCompactSSE(body, model)
	default:
		return nil, fmt.Errorf("%w: unsupported content type", v2ErrCompactInvalid)
	}
}

func v2ParseCompactJSON(body io.Reader, model string) (json.RawMessage, error) {
	data, err := io.ReadAll(io.LimitReader(body, v2CompactResultLimit+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", v2ErrCompactInvalid, err)
	}
	if len(data) > v2CompactResultLimit {
		return nil, v2ErrCompactTooLarge
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	var response v2CompactResponse
	if err := decoder.Decode(&response); err != nil {
		return nil, fmt.Errorf("%w: %v", v2ErrCompactInvalid, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, v2ErrCompactInvalid
	}
	if response.Model != "" && response.Model != model {
		return nil, v2ErrCompactModelMismatch
	}
	if len(response.Error) > 0 && string(response.Error) != "null" {
		return nil, v2ErrCompactFailed
	}
	if response.Status != "completed" {
		return nil, v2ErrCompactIncomplete
	}
	return v2SelectCompactOutput(response.Output)
}

func v2ParseCompactSSE(body io.Reader, model string) (json.RawMessage, error) {
	reader := bufio.NewReaderSize(body, 32*1024)
	var consumed int64
	var frame bytes.Buffer
	items := make(map[string]v2CompactItem)
	indices := make(map[int]string)
	var completed *v2CompactResponse

	processFrame := func() error {
		payload, name := v2SSEPayload(frame.Bytes())
		frame.Reset()
		if len(payload) == 0 {
			return nil
		}
		var event v2CompactSSEEvent
		if err := json.Unmarshal(payload, &event); err != nil {
			return fmt.Errorf("%w: malformed SSE event", v2ErrCompactInvalid)
		}
		typ := event.Type
		if typ == "" {
			typ = name
		}
		if typ == "error" || typ == "response.failed" || typ == "response.incomplete" {
			return v2ErrCompactFailed
		}
		if typ == "" && len(event.Error) > 0 && string(event.Error) != "null" {
			return v2ErrCompactFailed
		}
		if typ == "response.output_text.delta" || typ == "response.output_text.done" ||
			typ == "response.function_call_arguments.delta" || typ == "response.function_call_arguments.done" ||
			typ == "response.custom_tool_call_input.delta" || typ == "response.custom_tool_call_input.done" {
			return v2ErrCompactInvalid
		}
		switch typ {
		case "response.output_item.added", "response.output_item.done":
			var item v2CompactItem
			if len(event.Item) == 0 || json.Unmarshal(event.Item, &item) != nil || item.Type == "" {
				return v2ErrCompactInvalid
			}
			if item.Type != "compaction" && item.Type != "compaction_summary" {
				return v2ErrCompactInvalid
			}
			if item.ID == "" && event.OutputIndex == nil {
				return v2ErrCompactInvalid
			}
			if event.OutputIndex != nil {
				item.Key = indices[*event.OutputIndex]
				index := *event.OutputIndex
				item.Index = &index
			}
			if item.ID != "" {
				idKey := "id:" + item.ID
				if item.Key != "" && item.Key != idKey {
					if prior, ok := items[item.Key]; ok && prior.ID != item.ID {
						return v2ErrCompactInvalid
					}
				}
				item.Key = idKey
			}
			if item.Key == "" {
				if event.OutputIndex != nil {
					item.Key = fmt.Sprintf("index:%d", *event.OutputIndex)
				} else {
					item.Key = "raw:" + string(event.Item)
				}
			}
			item.Raw = append(json.RawMessage(nil), event.Item...)
			if typ == "response.output_item.done" {
				item.Phase = "done"
			} else {
				item.Phase = "added"
			}
			if old, ok := items[item.Key]; ok {
				if old.Type != item.Type || old.ID != item.ID ||
					(old.EncryptedContent != "" && item.EncryptedContent != "" && old.EncryptedContent != item.EncryptedContent) ||
					(old.Index != nil && item.Index != nil && *old.Index != *item.Index) {
					return v2ErrCompactInvalid
				}
				if old.Phase == "done" && item.Phase == "added" {
					return nil
				}
				if old.Phase == item.Phase && !bytes.Equal(bytes.TrimSpace(old.Raw), bytes.TrimSpace(item.Raw)) {
					return v2ErrCompactInvalid
				}
			}
			items[item.Key] = item
			if event.OutputIndex != nil {
				indices[*event.OutputIndex] = item.Key
			}
		case "response.completed":
			if event.Response == nil {
				return v2ErrCompactInvalid
			}
			if event.Response.Model != "" && event.Response.Model != model {
				return v2ErrCompactModelMismatch
			}
			if event.Response.Status != "" && event.Response.Status != "completed" {
				return v2ErrCompactIncomplete
			}
			if len(event.Response.Error) > 0 && string(event.Response.Error) != "null" {
				return v2ErrCompactFailed
			}
			copy := *event.Response
			completed = &copy
		}
		return nil
	}

	for {
		line, err := reader.ReadString('\n')
		consumed += int64(len(line))
		if consumed > v2CompactResultLimit {
			return nil, v2ErrCompactTooLarge
		}
		if len(line) > 0 {
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				if frame.Len() > 0 {
					if err := processFrame(); err != nil {
						return nil, err
					}
					if completed != nil {
						return v2FinishSSECompact(items, *completed)
					}
				}
			} else if strings.HasPrefix(trimmed, "data:") || strings.HasPrefix(trimmed, "event:") {
				if frame.Len()+len(line) > v2CompactResultLimit {
					return nil, v2ErrCompactTooLarge
				}
				frame.WriteString(line)
			} else if strings.HasPrefix(trimmed, ":") {
				// Keepalive comments carry no protocol state.
			} else {
				return nil, v2ErrCompactInvalid
			}
		}
		if err != nil {
			if err != io.EOF {
				return nil, fmt.Errorf("%w: %v", v2ErrCompactInvalid, err)
			}
			if frame.Len() > 0 {
				if err := processFrame(); err != nil {
					return nil, err
				}
				if completed != nil {
					return v2FinishSSECompact(items, *completed)
				}
			}
			return nil, v2ErrCompactIncomplete
		}
	}
}

func v2SSEPayload(frame []byte) ([]byte, string) {
	var data []string
	var eventName string
	for _, line := range strings.Split(string(frame), "\n") {
		line = strings.TrimSuffix(line, "\r")
		if strings.HasPrefix(line, "data:") {
			value := strings.TrimPrefix(line, "data:")
			data = append(data, strings.TrimPrefix(value, " "))
		} else if strings.HasPrefix(line, "event:") {
			eventName = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		}
	}
	return []byte(strings.Join(data, "\n")), eventName
}

func v2FinishSSECompact(items map[string]v2CompactItem, response v2CompactResponse) (json.RawMessage, error) {
	var streamItems []json.RawMessage
	for _, item := range items {
		streamItems = append(streamItems, item.Raw)
	}
	if len(response.Output) > 0 {
		terminal, err := v2SelectCompactOutput(response.Output)
		if err != nil {
			return nil, err
		}
		var finalItem v2CompactItem
		if json.Unmarshal(terminal, &finalItem) != nil {
			return nil, v2ErrCompactInvalid
		}
		if len(streamItems) > 0 {
			if len(streamItems) != 1 {
				return nil, v2ErrCompactInvalid
			}
			matched := false
			for _, raw := range streamItems {
				var streamed v2CompactItem
				if json.Unmarshal(raw, &streamed) != nil {
					return nil, v2ErrCompactInvalid
				}
				if streamed.Type != finalItem.Type ||
					(streamed.ID != "" && finalItem.ID != "" && streamed.ID != finalItem.ID) ||
					(streamed.EncryptedContent != "" && finalItem.EncryptedContent != "" && streamed.EncryptedContent != finalItem.EncryptedContent) {
					return nil, v2ErrCompactInvalid
				}
				matched = true
			}
			if !matched {
				return nil, v2ErrCompactInvalid
			}
		}
		return terminal, nil
	}
	if len(streamItems) == 0 {
		return nil, v2ErrCompactInvalid
	}
	return v2SelectCompactOutput(streamItems)
}

func v2SelectCompactOutput(output []json.RawMessage) (json.RawMessage, error) {
	if len(output) != 1 {
		return nil, v2ErrCompactInvalid
	}
	var item v2CompactItem
	if json.Unmarshal(output[0], &item) != nil ||
		(item.Type != "compaction" && item.Type != "compaction_summary") ||
		strings.TrimSpace(item.EncryptedContent) == "" {
		return nil, v2ErrCompactInvalid
	}
	return append(json.RawMessage(nil), output[0]...), nil
}
