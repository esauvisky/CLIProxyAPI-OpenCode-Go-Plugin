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
	planMu.Lock()
	planByAuthID = make(map[string]string)
	planMu.Unlock()

	var seenURL string
	var seenSession string
	var seenOrg string
	var seenUsageUA string
	var seenUsageAuth string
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
		case strings.HasSuffix(seenURL, "/v1/usage"):
			seenUsageUA = gjson.GetBytes(raw, "headers.User-Agent.0").String()
			seenUsageAuth = gjson.GetBytes(raw, "headers.Authorization.0").String()
			return marshalJSONNoEscape(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"Content-Type": []string{"application/json"}},
				Body:       []byte(`{"usage":{"rolling":{"status":"ok","percent":30,"resetsAt":"2026-12-25T15:00:00.000Z"},"weekly":{"status":"rate-limited","percent":100,"resetsAt":"2026-12-28T00:00:00.000Z"},"monthly":{"status":"ok","percent":55,"resetsAt":"2027-01-01T00:00:00.000Z"}}}`),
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

	quotaReq, _ := json.Marshal(rpcQuotaFetchRequest{
		QuotaFetchRequest: pluginapi.QuotaFetchRequest{
			AuthID:      "opencode-go.json",
			StorageJSON: []byte(`{"type":"opencode-go","access_token":"st_tok","org_id":"org_abc"}`),
		},
	})
	quotaRaw, errQuota := handleQuotaFetch(quotaReq)
	if errQuota != nil {
		t.Fatalf("handleQuotaFetch: %v", errQuota)
	}
	if seenUsageAuth != "Bearer st_tok" || seenUsageUA != defaultUserAgent || seenOrg != "org_abc" {
		t.Fatalf("usage headers auth=%q ua=%q org=%q", seenUsageAuth, seenUsageUA, seenOrg)
	}
	if gjson.GetBytes(quotaRaw, "result.subscription.tierId").String() != "go-plus" {
		t.Fatalf("unexpected quota subscription: %s", string(quotaRaw))
	}
	groups := gjson.GetBytes(quotaRaw, "result.groups")
	if len(groups.Array()) != 1 {
		t.Fatalf("expected 1 shared quota group, got %d: %s", len(groups.Array()), groups.Raw)
	}
	group := groups.Get("0")
	if group.Get("displayName").String() != "OpenCode Go Allowance" {
		t.Fatalf("unexpected group displayName: %s", group.Raw)
	}
	if group.Get("buckets.0.window").String() != "5h" ||
		group.Get("buckets.0.remainingFraction").Float() != 0.7 ||
		group.Get("buckets.0.resetTime").String() != "2026-12-25T15:00:00.000Z" ||
		group.Get("buckets.0.description").String() != "5h" {
		t.Fatalf("unexpected 5h bucket: %s", group.Get("buckets.0").Raw)
	}
	if group.Get("buckets.1.window").String() != "weekly" ||
		group.Get("buckets.1.remainingFraction").Float() != 0 ||
		group.Get("buckets.1.resetTime").String() != "2026-12-28T00:00:00.000Z" ||
		group.Get("buckets.1.description").String() != "Weekly" {
		t.Fatalf("unexpected weekly bucket: %s", group.Get("buckets.1").Raw)
	}
	if group.Get("buckets.2.window").String() != "monthly" ||
		group.Get("buckets.2.remainingFraction").Float() != 0.45 ||
		group.Get("buckets.2.resetTime").String() != "2027-01-01T00:00:00.000Z" ||
		group.Get("buckets.2.description").String() != "Monthly" {
		t.Fatalf("unexpected monthly bucket: %s", group.Get("buckets.2").Raw)
	}
}

func TestQuotaFetchPlanOmittedWhenUnknownAndErrorsFailLoudly(t *testing.T) {
	prevHook := hostCallHook
	t.Cleanup(func() { hostCallHook = prevHook })
	planMu.Lock()
	planByAuthID = make(map[string]string)
	planMu.Unlock()

	// Describe reports SupportsReset=false and reset returns an error.
	descRaw, errDesc := handleQuotaDescribe(nil)
	if errDesc != nil {
		t.Fatalf("handleQuotaDescribe: %v", errDesc)
	}
	if gjson.GetBytes(descRaw, "result.supports_reset").Bool() {
		t.Fatalf("expected supports_reset=false, got %s", string(descRaw))
	}
	if _, errReset := handleQuotaReset(nil); errReset == nil {
		t.Fatalf("expected handleQuotaReset to return error")
	}

	// Missing credentials fail loudly.
	if _, errMissing := handleQuotaFetch([]byte(`{"auth_id":"empty.json"}`)); errMissing == nil {
		t.Fatalf("expected missing token to fail")
	}

	// Unknown plan omits subscription; explicit go-teams override sets subscription.
	hostCallHook = func(method string, payload any) (json.RawMessage, error) {
		return marshalJSONNoEscape(pluginapi.HTTPResponse{
			StatusCode: http.StatusOK,
			Body:       []byte(`{"usage":{"rolling":{"status":"ok","percent":0,"resetsAt":"2026-12-25T15:00:00.000Z"},"weekly":{"status":"ok","percent":12,"resetsAt":"2026-12-28T00:00:00.000Z"},"monthly":{"status":"ok","percent":25,"resetsAt":"2027-01-01T00:00:00.000Z"}}}`),
		})
	}
	unknownReq, _ := json.Marshal(rpcQuotaFetchRequest{
		QuotaFetchRequest: pluginapi.QuotaFetchRequest{
			AuthID:     "unknown-plan.json",
			Attributes: map[string]string{"api_key": "oc_sk_test"},
		},
	})
	unknownRaw, errUnknown := handleQuotaFetch(unknownReq)
	if errUnknown != nil {
		t.Fatalf("handleQuotaFetch unknown plan: %v", errUnknown)
	}
	if gjson.GetBytes(unknownRaw, "result.subscription").Exists() {
		t.Fatalf("expected subscription omitted when plan unknown, got %s", string(unknownRaw))
	}

	teamsReq, _ := json.Marshal(rpcQuotaFetchRequest{
		QuotaFetchRequest: pluginapi.QuotaFetchRequest{
			AuthID:     "teams.json",
			Attributes: map[string]string{"api_key": "oc_sk_test", "plan": "go-teams"},
		},
	})
	teamsRaw, errTeams := handleQuotaFetch(teamsReq)
	if errTeams != nil {
		t.Fatalf("handleQuotaFetch go-teams: %v", errTeams)
	}
	if gjson.GetBytes(teamsRaw, "result.subscription.tierId").String() != "go-teams" {
		t.Fatalf("expected go-teams subscription, got %s", string(teamsRaw))
	}

	// Upstream 403 error fails loudly with upstream message.
	hostCallHook = func(method string, payload any) (json.RawMessage, error) {
		return marshalJSONNoEscape(pluginapi.HTTPResponse{
			StatusCode: http.StatusForbidden,
			Body:       []byte(`{"type":"error","error":{"type":"EntitlementError","message":"OpenCode Go subscription required."}}`),
		})
	}
	if _, err403 := handleQuotaFetch(unknownReq); err403 == nil || !strings.Contains(err403.Error(), "OpenCode Go subscription required.") {
		t.Fatalf("expected 403 error with upstream message, got %v", err403)
	}

	// Malformed/incomplete usage JSON fails loudly.
	hostCallHook = func(method string, payload any) (json.RawMessage, error) {
		return marshalJSONNoEscape(pluginapi.HTTPResponse{
			StatusCode: http.StatusOK,
			Body:       []byte(`{"usage":{"rolling":{"status":"ok","percent":0}}}`),
		})
	}
	if _, errIncomplete := handleQuotaFetch(unknownReq); errIncomplete == nil {
		t.Fatalf("expected incomplete /v1/usage payload to fail")
	}
}

func TestParseAndRefreshPreserveHostManagedCredentialFields(t *testing.T) {
	stored := map[string]any{
		"type":          "opencode-go",
		"access_token":  "st_old",
		"refresh_token": "rt_old",
		"api_key":       "oc_sk_test",
		"expires_at_ms": float64(4102444800000),
		"email":         "user@example.com",
		"org_id":        "org_123",
		"prefix":        "opencode-go",
		"proxy_url":     "http://proxy.invalid:8080",
		"disabled":      true,
		"custom_note":   "keep me",
	}
	raw, _ := json.Marshal(stored)
	cred, ok := parseStoredCredential(raw)
	if !ok {
		t.Fatal("credential did not parse")
	}
	authData := buildAuthDataFromCredential(cred, "opencode-go-user.json", "")
	if authData.Prefix != "opencode-go" {
		t.Fatalf("prefix lost: %q", authData.Prefix)
	}
	if authData.ProxyURL != "http://proxy.invalid:8080" {
		t.Fatalf("proxy_url lost: %q", authData.ProxyURL)
	}
	if !authData.Disabled {
		t.Fatal("disabled flag lost")
	}
	var saved map[string]any
	if err := json.Unmarshal(authData.StorageJSON, &saved); err != nil {
		t.Fatalf("storage json: %v", err)
	}
	for key, want := range map[string]any{
		"prefix":      "opencode-go",
		"proxy_url":   "http://proxy.invalid:8080",
		"disabled":    true,
		"custom_note": "keep me",
	} {
		if saved[key] != want {
			t.Fatalf("storage field %q = %v, want %v", key, saved[key], want)
		}
	}

	// A token refresh overlays new tokens without dropping the same fields.
	cred.AccessToken = "st_new"
	refreshed := buildAuthDataFromCredential(cred, "opencode-go-user.json", "")
	var refreshedStorage map[string]any
	if err := json.Unmarshal(refreshed.StorageJSON, &refreshedStorage); err != nil {
		t.Fatalf("refreshed storage json: %v", err)
	}
	if refreshedStorage["access_token"] != "st_new" {
		t.Fatalf("refresh did not update the token: %v", refreshedStorage["access_token"])
	}
	if refreshedStorage["prefix"] != "opencode-go" || refreshedStorage["custom_note"] != "keep me" {
		t.Fatalf("refresh dropped host fields: %v", refreshedStorage)
	}
	if refreshed.Prefix != "opencode-go" || !refreshed.Disabled {
		t.Fatalf("refresh lost prefix/disabled: %+v", refreshed)
	}
}
