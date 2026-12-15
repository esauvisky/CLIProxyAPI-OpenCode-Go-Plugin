package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
	"github.com/tidwall/gjson"
)

func TestDeviceOAuthFlowAndCredentialParse(t *testing.T) {
	prevHook := hostCallHook
	t.Cleanup(func() { hostCallHook = prevHook })

	hostCallHook = func(method string, payload any) (json.RawMessage, error) {
		if method != pluginabi.MethodHostHTTPDo {
			t.Fatalf("unexpected host method: %s", method)
		}
		raw, _ := json.Marshal(payload)
		targetURL := gjson.GetBytes(raw, "url").String()
		switch {
		case strings.HasSuffix(targetURL, "/auth/device/code"):
			return marshalJSONNoEscape(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Body:       []byte(`{"device_code":"dev-123","user_code":"ABCD-EFGH","verification_uri":"/console/device","verification_uri_complete":"/console/device?user_code=ABCD-EFGH&client_id=opencode-cli","expires_in":600,"interval":5}`),
			})
		case strings.HasSuffix(targetURL, "/auth/device/token"):
			return marshalJSONNoEscape(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Body:       []byte(`{"access_token":"st_test_token","refresh_token":"rt_test_refresh","expires_in":3600,"org_id":"org_123"}`),
			})
		case strings.HasSuffix(targetURL, "/api/user"):
			return marshalJSONNoEscape(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Body:       []byte(`{"id":"user_123","email":"user@example.com"}`),
			})
		case strings.HasSuffix(targetURL, "/api/orgs"):
			return marshalJSONNoEscape(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Body:       []byte(`[{"id":"org_123","name":"Personal"}]`),
			})
		case strings.HasSuffix(targetURL, "/openai/v1/chat/completions"):
			return marshalJSONNoEscape(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Body:       []byte(`{"usage":{"opencode":{"billing_source":"go"}}}`),
			})
		default:
			t.Fatalf("unexpected URL: %s", targetURL)
			return nil, nil
		}
	}

	startRaw, errStart := handleAuthLoginStart([]byte(`{}`))
	if errStart != nil {
		t.Fatalf("handleAuthLoginStart: %v", errStart)
	}
	var startEnv struct {
		OK     bool                             `json:"ok"`
		Result pluginapi.AuthLoginStartResponse `json:"result"`
	}
	if err := json.Unmarshal(startRaw, &startEnv); err != nil {
		t.Fatalf("unmarshal start: %v", err)
	}
	if !strings.HasPrefix(startEnv.Result.URL, "https://opencode.ai/console/device?user_code=ABCD-EFGH") {
		t.Fatalf("unexpected verification URL: %s", startEnv.Result.URL)
	}

	pollReq, _ := json.Marshal(rpcAuthLoginPollRequest{
		AuthLoginPollRequest: pluginapi.AuthLoginPollRequest{
			Provider: pluginID,
			State:    startEnv.Result.State,
		},
	})
	pollRaw, errPoll := handleAuthLoginPoll(pollReq)
	if errPoll != nil {
		t.Fatalf("handleAuthLoginPoll: %v", errPoll)
	}
	var pollEnv struct {
		OK     bool                            `json:"ok"`
		Result pluginapi.AuthLoginPollResponse `json:"result"`
	}
	if err := json.Unmarshal(pollRaw, &pollEnv); err != nil {
		t.Fatalf("unmarshal poll: %v", err)
	}
	if pollEnv.Result.Status != pluginapi.AuthLoginStatusSuccess {
		t.Fatalf("poll status = %s, message = %s", pollEnv.Result.Status, pollEnv.Result.Message)
	}
	if pollEnv.Result.Auth.Attributes["header:x-opencode-session"] != "cpa-main" {
		t.Fatalf("expected x-opencode-session=cpa-main, got %#v", pollEnv.Result.Auth.Attributes)
	}
	if pollEnv.Result.Auth.Attributes["header:User-Agent"] != defaultUserAgent {
		t.Fatalf("expected header:User-Agent=%q, got %#v", defaultUserAgent, pollEnv.Result.Auth.Attributes)
	}
	if _, hasBaseURL := pollEnv.Result.Auth.Attributes["base_url"]; hasBaseURL {
		t.Fatalf("auth attributes must not set base_url (causes host OpenAI-compat hijack): %#v", pollEnv.Result.Auth.Attributes)
	}
	if pollEnv.Result.Auth.Attributes["org_id"] != "org_123" {
		t.Fatalf("expected org_id=org_123, got %#v", pollEnv.Result.Auth.Attributes)
	}
}

func TestUserAgentEnforcedAgainstClientOverride(t *testing.T) {
	prevHook := hostCallHook
	t.Cleanup(func() { hostCallHook = prevHook })

	var seenUA string
	hostCallHook = func(method string, payload any) (json.RawMessage, error) {
		raw, _ := json.Marshal(payload)
		seenUA = gjson.GetBytes(raw, "headers.User-Agent.0").String()
		return marshalJSONNoEscape(pluginapi.HTTPResponse{
			StatusCode: http.StatusOK,
			Headers:    http.Header{"Content-Type": []string{"application/json"}},
			Body:       []byte(`{"id":"chatcmpl-ua","object":"chat.completion","model":"deepseek-v4.1-flash","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}]}`),
		})
	}

	execReq, _ := json.Marshal(rpcExecutorRequest{
		ExecutorRequest: pluginapi.ExecutorRequest{
			AuthID:         "opencode-go.json",
			AuthProvider:   pluginID,
			Model:          "deepseek-v4.1-flash",
			Format:         "openai",
			SourceFormat:   "openai",
			Headers:        http.Header{"User-Agent": []string{"Python-urllib/3.12"}},
			Payload:        []byte(`{"model":"deepseek-v4.1-flash","messages":[{"role":"user","content":"hi"}]}`),
			StorageJSON:    []byte(`{"type":"opencode-go","access_token":"st_tok","org_id":"org_abc"}`),
			AuthAttributes: map[string]string{"org_id": "org_abc"},
		},
	})
	if _, errExec := handleExecutorExecute(execReq); errExec != nil {
		t.Fatalf("handleExecutorExecute: %v", errExec)
	}
	if seenUA != defaultUserAgent {
		t.Fatalf("execute User-Agent = %q, want %q", seenUA, defaultUserAgent)
	}

	seenUA = ""
	httpReq, _ := json.Marshal(rpcExecutorHTTPRequest{
		ExecutorHTTPRequest: pluginapi.ExecutorHTTPRequest{
			Method:      http.MethodPost,
			URL:         "https://opencode.ai/inference/go/openai/v1/chat/completions",
			Headers:     http.Header{"User-Agent": []string{"Python-urllib/3.12"}},
			Body:        []byte(`{"model":"deepseek-v4.1-flash"}`),
			StorageJSON: []byte(`{"type":"opencode-go","access_token":"st_tok","org_id":"org_abc"}`),
		},
	})
	if _, errHTTP := handleExecutorHTTPRequest(httpReq); errHTTP != nil {
		t.Fatalf("handleExecutorHTTPRequest: %v", errHTTP)
	}
	if seenUA != defaultUserAgent {
		t.Fatalf("http_request User-Agent = %q, want %q", seenUA, defaultUserAgent)
	}
}

func TestExecuteRoutesAcrossAllFourProtocolsAndTracksAllowance(t *testing.T) {
	prevHook := hostCallHook
	t.Cleanup(func() { hostCallHook = prevHook })
	_, _ = handleQuotaReset(nil)

	var seenURL string
	var seenSession string
	var seenOrg string
	hostCallHook = func(method string, payload any) (json.RawMessage, error) {
		raw, _ := json.Marshal(payload)
		seenURL = gjson.GetBytes(raw, "url").String()
		seenSession = gjson.GetBytes(raw, "headers.X-Opencode-Session.0").String()
		if seenSession == "" {
			seenSession = gjson.GetBytes(raw, "headers.x-opencode-session.0").String()
		}
		seenOrg = gjson.GetBytes(raw, "headers.X-Opencode-Org-Id.0").String()
		if seenOrg == "" {
			seenOrg = gjson.GetBytes(raw, "headers.x-opencode-org-id.0").String()
		}
		switch {
		case strings.HasSuffix(seenURL, "/v1/usage"):
			if gjson.GetBytes(raw, "method").String() != http.MethodGet ||
				gjson.GetBytes(raw, "headers.Authorization.0").String() != "Bearer st_tok" || seenOrg != "org_abc" {
				t.Fatal("usage request did not use the selected credential and organization")
			}
			return marshalJSONNoEscape(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Body:       []byte(`{"usage":{"rolling":{"percent":4,"resetsAt":"2026-12-16T02:10:49Z"},"weekly":{"percent":100,"resetsAt":"2026-12-21T00:00:00Z"},"monthly":{"percent":14,"resetsAt":"2027-01-14T23:05:07Z"}}}`),
			})
		case strings.Contains(seenURL, "/openai/v1/chat/completions"):
			return marshalJSONNoEscape(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"Content-Type": []string{"application/json"}},
				Body:       []byte(`{"id":"chatcmpl-1","object":"chat.completion","model":"glm-5.3","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"hello"}}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,"opencode":{"billing_source":"go-plus","list_cost":0.001,"allowance":0.004,"tokens":{"input":10,"output":5}}}}`),
			})
		case strings.Contains(seenURL, "/openai/v1/responses"):
			return marshalJSONNoEscape(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"Content-Type": []string{"application/json"}},
				Body:       []byte(`{"id":"resp_1","object":"response","status":"completed","model":"gpt-6-luna","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hello"}]}],"usage":{"input_tokens":10,"output_tokens":5,"total_tokens":15,"opencode":{"billing_source":"go-plus","list_cost":0.002,"allowance":0.008,"tokens":{"input":10,"output":5}}}}`),
			})
		case strings.Contains(seenURL, "/anthropic/v1/messages"):
			return marshalJSONNoEscape(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"Content-Type": []string{"application/json"}},
				Body:       []byte(`{"id":"msg_1","type":"message","role":"assistant","model":"qwen3.8-max","stop_reason":"end_turn","content":[{"type":"text","text":"hello"}],"usage":{"input_tokens":10,"output_tokens":5,"opencode":{"billing_source":"go-plus","list_cost":0.003,"allowance":0.006,"tokens":{"input":10,"output":5}}}}`),
			})
		case strings.Contains(seenURL, "/google/v1beta/models/gemini-4-argon:generateContent"):
			return marshalJSONNoEscape(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"Content-Type": []string{"application/json"}},
				Body:       []byte(`{"candidates":[{"content":{"role":"model","parts":[{"text":"hello"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5,"totalTokenCount":15,"opencode":{"billing_source":"go-plus","list_cost":0.004,"allowance":0.008,"tokens":{"input":10,"output":5}}}}`),
			})
		default:
			t.Fatalf("unexpected upstream URL: %s", seenURL)
			return nil, nil
		}
	}

	cases := []struct {
		model    string
		wantPath string
	}{
		{"glm-5.3(high)", "/openai/v1/chat/completions"},
		{"gpt-6-luna(high)", "/openai/v1/responses"},
		{"qwen3.8-max(high)", "/anthropic/v1/messages"},
		{"gemini-4-argon(high)", "/google/v1beta/models/gemini-4-argon:generateContent"},
	}

	for _, tc := range cases {
		execReq, _ := json.Marshal(rpcExecutorRequest{
			ExecutorRequest: pluginapi.ExecutorRequest{
				AuthID:         "opencode-go.json",
				AuthProvider:   pluginID,
				Model:          tc.model,
				Format:         "claude",
				SourceFormat:   "claude",
				Payload:        []byte(`{"model":"` + tc.model + `","max_tokens":128,"messages":[{"role":"user","content":"hi"}]}`),
				StorageJSON:    []byte(`{"type":"opencode-go","access_token":"st_tok","org_id":"org_abc"}`),
				AuthAttributes: map[string]string{"org_id": "org_abc"},
			},
		})
		rawResp, errExec := handleExecutorExecute(execReq)
		if errExec != nil {
			t.Fatalf("execute %s: %v", tc.model, errExec)
		}
		if !strings.HasSuffix(seenURL, tc.wantPath) {
			t.Fatalf("model %s routed to %s, want suffix %s", tc.model, seenURL, tc.wantPath)
		}
		if seenSession != "cpa-main" || seenOrg != "org_abc" {
			t.Fatalf("headers session=%q org=%q, want cpa-main / org_abc", seenSession, seenOrg)
		}
		var env struct {
			OK     bool                       `json:"ok"`
			Result pluginapi.ExecutorResponse `json:"result"`
		}
		if err := json.Unmarshal(rawResp, &env); err != nil {
			t.Fatalf("decode execute response: %v", err)
		}
		if len(env.Result.Payload) == 0 {
			t.Fatalf("empty translated payload for %s", tc.model)
		}
	}

	if _, errModels := handleModelForAuth([]byte(`{"AuthID":"opencode-go.json","AuthProvider":"opencode-go","Attributes":{"excluded_models":"gpt-*"}}`)); errModels != nil {
		t.Fatalf("handleModelForAuth: %v", errModels)
	}
	quotaReq, _ := json.Marshal(rpcQuotaFetchRequest{QuotaFetchRequest: pluginapi.QuotaFetchRequest{
		AuthID:      "opencode-go.json",
		StorageJSON: []byte(`{"type":"opencode-go","access_token":"st_tok","org_id":"org_abc"}`),
	}})
	quotaRaw, errQuota := handleQuotaFetch(quotaReq)
	if errQuota != nil {
		t.Fatalf("handleQuotaFetch: %v", errQuota)
	}
	if gjson.GetBytes(quotaRaw, "result.subscription.tierId").String() != "go-plus" {
		t.Fatalf("unexpected quota subscription: %s", string(quotaRaw))
	}
	groups := gjson.GetBytes(quotaRaw, "result.groups")
	account := groups.Get(`0`)
	if account.Get("displayName").String() != "Account usage" ||
		account.Get("buckets.0.remainingFraction").Float() != 0.96 ||
		!account.Get("buckets.1.remainingFraction").Exists() || account.Get("buckets.1.remainingFraction").Float() != 0 ||
		account.Get("buckets.2.remainingFraction").Float() != 0.86 ||
		account.Get("buckets.0.resetTime").String() != "2026-12-16T02:10:49Z" {
		t.Fatalf("unexpected live account usage: %s", account.Raw)
	}
	// GLM-5.3 on Go Plus: $120/mo cap, so the 5h window is $24 and the weekly window $60.
	glm := groups.Get(`#(displayName=="GLM-5.3 (local estimate)")`)
	if glm.Get("buckets.0.description").String() != "$0.0040 / $24.00 allowance used (100.0% remaining)" ||
		glm.Get("buckets.1.description").String() != "$0.0040 / $60.00 allowance used (100.0% remaining)" {
		t.Fatalf("unexpected GLM-5.3 group: %s", glm.Raw)
	}
	if groups.Get(`#(displayName=="Beam Free (local estimate)").buckets.0.remainingFraction`).Float() != 1 {
		t.Fatalf("Beam Free not reported unlimited: %s", groups.Raw)
	}
	if groups.Get(`#(displayName=="GPT-6 Luna (local estimate)")`).Exists() {
		t.Fatalf("excluded model GPT-6 Luna has a quota group: %s", groups.Raw)
	}
	if groups.Get(`#(displayName=="GLM-5.1 (local estimate)")`).Exists() {
		t.Fatalf("model without a published cap has a quota group: %s", groups.Raw)
	}
}
