// Copyright 2026 The InfiniFlow Authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package handler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"ragflow/internal/agent/canvas"
)

// webhookWorkflowLoader runs real canvas nodes while replacing database-backed
// canvas loading.
//
// It also performs one production step by hand: Invoke is called with
// {"webhook_payload": payload} already in the input map. That is what makes
// these tests prove "Begin consumes the payload" and nothing more — the step
// that used to drop the payload lives in service.RunAgent, so it is covered by
// internal/service/agent_webhook_input_test.go (doc/370 §7.2.3). Without that
// split the suite stayed green while every real webhook run failed.
type webhookWorkflowLoader struct{ *fakeCanvasLoader }

// RunAgentWithWebhook forwards the cleaned HTTP payload into a compiled Begin-to-Message workflow.
func (f *webhookWorkflowLoader) RunAgentWithWebhook(ctx context.Context, _ string, payload map[string]any) (<-chan canvas.RunEvent, error) {
	raw, err := json.Marshal(f.canvas.DSL)
	if err != nil {
		return nil, err
	}
	var workflow canvas.Canvas
	if err := json.Unmarshal(raw, &workflow); err != nil {
		return nil, err
	}
	compiled, err := canvas.Compile(ctx, &workflow)
	if err != nil {
		return nil, err
	}
	state := canvas.NewCanvasState("header-run", "header-session")
	ctx = canvas.WithState(ctx, state)
	if _, err := compiled.Workflow.Invoke(ctx, map[string]any{"query": "", "webhook_payload": payload}); err != nil {
		return nil, err
	}
	content, err := state.GetVar("message@content")
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(map[string]any{"content": content})
	if err != nil {
		return nil, err
	}
	events := make(chan canvas.RunEvent, 1)
	events <- canvas.RunEvent{Type: "message", Data: string(data)}
	close(events)
	return events, nil
}

// TestWebhookRequestSectionReachesDownstreamMessage covers Begin's `request`
// output. `begin@request.*` is the whole parsed request — including fields the
// operator did not declare in the schema, which is the reason Python exposes it
// (api/apps/canvas.py:509-510). Without it, imported canvases that reference
// `begin@request.body.<field>` fail with "Can't find variable" even though
// `begin@body.<field>` works.
func TestWebhookRequestSectionReachesDownstreamMessage(t *testing.T) {
	cv := makeWebhookCanvas("c1", "u-1", "Webhook", map[string]any{
		"execution_mode": "Streaming",
		// schema declares only order_id, so `amount` and `content_type` are
		// reachable *only* through the raw request section.
		"schema": map[string]any{"body": map[string]any{
			"properties": map[string]any{"order_id": map[string]any{"type": "string"}},
			"required":   []any{"order_id"},
		}},
	})
	components := cv.DSL["components"].(map[string]any)
	components["begin"].(map[string]any)["downstream"] = []string{"message"}
	components["message"] = map[string]any{
		"obj": map[string]any{"component_name": "Message", "params": map[string]any{
			"content": "{{begin@request.body.order_id}}/{{begin@request.body.amount}}/{{begin@request.content_type}}",
		}},
		"upstream": []string{"begin"},
	}
	h := newWebhookTestAgentHandler(&webhookWorkflowLoader{&fakeCanvasLoader{canvas: cv}})
	h.webhookTraceAppender = func(context.Context, string, time.Time, bool, canvas.RunEvent) {}
	c, w := webhookCtx("POST", "/api/v1/agents/c1/webhook/test", `{"order_id":"A-1001","amount":12.5}`, "application/json")

	h.Webhook(c)

	var result struct {
		Message string `json:"message"`
		Success bool   `json:"success"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode response: %v; body=%s", err, w.Body.String())
	}
	// 12.5 arrives as a float from JSON; the template prints it as %v.
	if !result.Success || result.Message != "A-1001/12.5/application/json" {
		t.Fatalf("downstream response = %s, want the raw request fields", w.Body.String())
	}
}

// TestWebhookHeaderReachesDownstreamMessage covers HTTP parsing, schema extraction, Begin outputs and Message resolution.
func TestWebhookHeaderReachesDownstreamMessage(t *testing.T) {
	for _, field := range []string{"x-request-id", "X-Request-ID", "request_id"} {
		t.Run(field, func(t *testing.T) {
			cv := makeWebhookCanvas("c1", "u-1", "Webhook", map[string]any{
				"execution_mode": "Streaming",
				"schema": map[string]any{"headers": map[string]any{
					"properties": map[string]any{field: map[string]any{"type": "string"}},
					"required":   []any{field},
				}},
			})
			components := cv.DSL["components"].(map[string]any)
			components["begin"].(map[string]any)["downstream"] = []string{"message"}
			components["message"] = map[string]any{
				"obj":      map[string]any{"component_name": "Message", "params": map[string]any{"content": "{{begin@headers." + field + "}}"}},
				"upstream": []string{"begin"},
			}
			h := newWebhookTestAgentHandler(&webhookWorkflowLoader{&fakeCanvasLoader{canvas: cv}})
			h.webhookTraceAppender = func(context.Context, string, time.Time, bool, canvas.RunEvent) {}
			c, w := webhookCtx("POST", "/api/v1/agents/c1/webhook/test", `{}`, "application/json")
			c.Request.Header.Set(field, "request-123")
			h.Webhook(c)
			var result struct {
				Message string `json:"message"`
				Success bool   `json:"success"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if !result.Success || result.Message != "request-123" {
				t.Fatalf("downstream response = %s, want original header value", w.Body.String())
			}
		})
	}
}

// TestWebhookBodyReachesDownstreamMessage covers the `begin@body.*` path the
// 151 lab canvas renders ({begin@body.device_id} in the Invoke). request.* and
// headers.* have their own tests; body is the one the workorder scenario
// actually types into the template, so it gets pinned at the same layer too.
func TestWebhookBodyReachesDownstreamMessage(t *testing.T) {
	cv := makeWebhookCanvas("c1", "u-1", "Webhook", map[string]any{
		"execution_mode": "Streaming",
		"schema": map[string]any{"body": map[string]any{
			"properties": map[string]any{
				"device_id":  map[string]any{"type": "string"},
				"alert_code": map[string]any{"type": "string"},
			},
			"required": []any{"device_id"},
		}},
	})
	components := cv.DSL["components"].(map[string]any)
	components["begin"].(map[string]any)["downstream"] = []string{"message"}
	components["message"] = map[string]any{
		"obj": map[string]any{"component_name": "Message", "params": map[string]any{
			"content": "{{begin@body.device_id}}/{{begin@body.alert_code}}",
		}},
		"upstream": []string{"begin"},
	}
	h := newWebhookTestAgentHandler(&webhookWorkflowLoader{&fakeCanvasLoader{canvas: cv}})
	h.webhookTraceAppender = func(context.Context, string, time.Time, bool, canvas.RunEvent) {}
	c, w := webhookCtx("POST", "/api/v1/agents/c1/webhook/test", `{"device_id":"CNC-07","alert_code":"E-1042"}`, "application/json")

	h.Webhook(c)

	var result struct {
		Message string `json:"message"`
		Success bool   `json:"success"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode response: %v; body=%s", err, w.Body.String())
	}
	if !result.Success || result.Message != "CNC-07/E-1042" {
		t.Fatalf("downstream response = %s, want the body fields", w.Body.String())
	}
}

// TestWebhookQueryReachesDownstreamMessage covers `begin@query.*`: the third
// sibling section of the same Begin output map. Same code path in Begin, but
// the three sections are what the editor exposes one by one — pinning one and
// calling the others covered is how the 500 above stayed invisible.
func TestWebhookQueryReachesDownstreamMessage(t *testing.T) {
	cv := makeWebhookCanvas("c1", "u-1", "Webhook", map[string]any{
		"execution_mode": "Streaming",
		"schema": map[string]any{"query": map[string]any{
			"properties": map[string]any{"source": map[string]any{"type": "string"}},
			"required":   []any{"source"},
		}},
	})
	components := cv.DSL["components"].(map[string]any)
	components["begin"].(map[string]any)["downstream"] = []string{"message"}
	components["message"] = map[string]any{
		"obj": map[string]any{"component_name": "Message", "params": map[string]any{
			"content": "from {{begin@query.source}}",
		}},
		"upstream": []string{"begin"},
	}
	h := newWebhookTestAgentHandler(&webhookWorkflowLoader{&fakeCanvasLoader{canvas: cv}})
	h.webhookTraceAppender = func(context.Context, string, time.Time, bool, canvas.RunEvent) {}
	c, w := webhookCtx("POST", "/api/v1/agents/c1/webhook/test", `{}`, "application/json")
	c.Request.URL.RawQuery = "source=erp"

	h.Webhook(c)

	var result struct {
		Message string `json:"message"`
		Success bool   `json:"success"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode response: %v; body=%s", err, w.Body.String())
	}
	if !result.Success || result.Message != "from erp" {
		t.Fatalf("downstream response = %s, want the query field", w.Body.String())
	}
}

// TestWebhookUnknownTemplateFieldIsAnErrorNotSilence pins the failure shape the
// negative direction needs: a template referencing a field the payload does not
// carry must fail the call with a named variable, not render as empty string.
// "Rendered successfully but nothing is there" is the disguise the 500 above
// wore for weeks — a canvas that only asserts 200 would call that pass.
func TestWebhookUnknownTemplateFieldIsAnErrorNotSilence(t *testing.T) {
	cv := makeWebhookCanvas("c1", "u-1", "Webhook", map[string]any{
		"execution_mode": "Streaming",
		"schema": map[string]any{"body": map[string]any{
			"properties": map[string]any{"device_id": map[string]any{"type": "string"}},
			"required":   []any{"device_id"},
		}},
	})
	components := cv.DSL["components"].(map[string]any)
	components["begin"].(map[string]any)["downstream"] = []string{"message"}
	components["message"] = map[string]any{
		"obj": map[string]any{"component_name": "Message", "params": map[string]any{
			// alert_code is not in the schema, so no output carries it.
			"content": "code={{begin@body.alert_code}}",
		}},
		"upstream": []string{"begin"},
	}
	h := newWebhookTestAgentHandler(&webhookWorkflowLoader{&fakeCanvasLoader{canvas: cv}})
	h.webhookTraceAppender = func(context.Context, string, time.Time, bool, canvas.RunEvent) {}
	c, w := webhookCtx("POST", "/api/v1/agents/c1/webhook/test", `{"device_id":"CNC-07"}`, "application/json")

	h.Webhook(c)

	var result struct {
		Message string `json:"message"`
		Success bool   `json:"success"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode response: %v; body=%s", err, w.Body.String())
	}
	if result.Success {
		t.Fatalf("missing field must fail the call, got message=%q", result.Message)
	}
	if strings.Contains(result.Message, "code=") {
		t.Fatalf("the template must not render: message=%q", result.Message)
	}
}

// TestWebhookBodyReachesInvokeVariables is the 151 lab canvas in miniature:
// Begin(Webhook) → Invoke, with the Invoke's `variables` rows bound by
// `ref: begin@body.*` rather than a literal. The lab only ever asserted
// "a workorder row appeared", so a canvas that sends an empty body passed;
// measured 2026-12-07 on 151 the mock recorded `{}` for all four shapes
// (literal, sys.query, begin@body.*, begin@webhook_payload.body.*).
// This test pins the shape the lab actually uses, so the answer comes from
// the engine's own code instead of another round trip.
func TestWebhookBodyReachesInvokeVariables(t *testing.T) {
	var gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		gotBody = string(raw)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"accepted":true,"workorder_id":"WO-0001"}`))
	}))
	defer srv.Close()
	// Invoke's SSRF guard refuses loopback unless ALLOW_ANY_HOST is on; the
	// existing component tests use the same switch.
	t.Setenv("ALLOW_ANY_HOST", "true")

	cv := makeWebhookCanvas("c1", "u-1", "Webhook", map[string]any{
		"execution_mode": "Streaming",
		"schema": map[string]any{"body": map[string]any{
			"properties": map[string]any{
				"device_id":  map[string]any{"type": "string"},
				"alert_code": map[string]any{"type": "string"},
			},
		}},
	})
	components := cv.DSL["components"].(map[string]any)
	components["begin"].(map[string]any)["downstream"] = []string{"workorder"}
	components["workorder"] = map[string]any{
		"obj": map[string]any{"component_name": "Invoke", "params": map[string]any{
			"url":     srv.URL,
			"method":  "POST",
			"timeout": 10,
			"variables": []any{
				map[string]any{"key": "device_id", "type": "string", "value": "",
					"ref": "begin@body.device_id"},
				map[string]any{"key": "alert_code", "type": "string", "value": "",
					"ref": "begin@body.alert_code"},
			},
		}},
		"upstream":   []string{"begin"},
		"downstream": []string{"message"},
	}
	components["message"] = map[string]any{
		"obj": map[string]any{"component_name": "Message", "params": map[string]any{
			"content": "{{workorder@result}}",
		}},
		"upstream": []string{"workorder"},
	}
	h := newWebhookTestAgentHandler(&webhookWorkflowLoader{&fakeCanvasLoader{canvas: cv}})
	h.webhookTraceAppender = func(context.Context, string, time.Time, bool, canvas.RunEvent) {}
	c, w := webhookCtx("POST", "/api/v1/agents/c1/webhook/test",
		`{"device_id":"CNC-07","alert_code":"E-1042"}`, "application/json")

	h.Webhook(c)

	if w.Code != http.StatusOK {
		t.Fatalf("webhook status = %d; body=%s", w.Code, w.Body.String())
	}
	var sent map[string]any
	if err := json.Unmarshal([]byte(gotBody), &sent); err != nil {
		t.Fatalf("Invoke sent %q, want JSON: %v", gotBody, err)
	}
	if sent["device_id"] != "CNC-07" || sent["alert_code"] != "E-1042" {
		t.Fatalf("Invoke sent %q, want the request body fields", gotBody)
	}
}
