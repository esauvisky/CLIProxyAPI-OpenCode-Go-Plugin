package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
	"github.com/tidwall/gjson"
)

var (
	planMu       sync.RWMutex
	planByAuthID = make(map[string]string)
)

type rpcQuotaFetchRequest struct {
	pluginapi.QuotaFetchRequest
	HostCallbackID string `json:"host_callback_id,omitempty"`
}

type openCodeUsageWindow struct {
	Status   string   `json:"status"`
	Percent  *float64 `json:"percent"`
	ResetsAt string   `json:"resetsAt"`
}

type openCodeUsageResponse struct {
	Usage *struct {
		Rolling *openCodeUsageWindow `json:"rolling"`
		Weekly  *openCodeUsageWindow `json:"weekly"`
		Monthly *openCodeUsageWindow `json:"monthly"`
	} `json:"usage"`
}

func normalizePlanTier(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch {
	case s == "go-plus" || s == "goplus" || s == "plus" || strings.Contains(s, "go-plus") || strings.Contains(s, "go plus") || strings.Contains(s, "$40") || s == "40":
		return "go-plus"
	case s == "go-teams" || s == "goteams" || s == "teams" || strings.Contains(s, "go-teams") || strings.Contains(s, "go teams") || strings.Contains(s, "$20") || s == "20":
		return "go-teams"
	case s == "go" || strings.Contains(s, "$10") || s == "10":
		return "go"
	default:
		return ""
	}
}

func planTierAndLabel(plan string) (tier, label string) {
	switch normalizePlanTier(plan) {
	case "go-plus":
		return "go-plus", "OpenCode Go Plus ($40/mo)"
	case "go-teams":
		return "go-teams", "OpenCode Go Teams ($20/member/mo)"
	case "go":
		return "go", "OpenCode Go ($10/mo)"
	default:
		return "", ""
	}
}

func recordAuthPlanTier(authID, rawBillingSource string) {
	authID = strings.TrimSpace(authID)
	tier := normalizePlanTier(rawBillingSource)
	if authID == "" || tier == "" {
		return
	}
	planMu.Lock()
	planByAuthID[authID] = tier
	planMu.Unlock()
}

func recordOpenCodeBillingSource(authID string, proto wireProtocol, body []byte) {
	if len(body) == 0 {
		return
	}
	path := "usage.opencode.billing_source"
	if proto == wireProtocolGemini {
		path = "usageMetadata.opencode.billing_source"
	}
	recordAuthPlanTier(authID, gjson.GetBytes(body, path).String())
}

func observeOpenCodeStreamBillingSource(line []byte, dst *string) {
	if dst == nil || len(line) == 0 {
		return
	}
	trimmed := bytes.TrimSpace(line)
	if !bytes.HasPrefix(trimmed, []byte("data:")) {
		return
	}
	jsonPart := bytes.TrimSpace(bytes.TrimPrefix(trimmed, []byte("data:")))
	if len(jsonPart) == 0 || bytes.Equal(jsonPart, []byte("[DONE]")) {
		return
	}
	for _, path := range []string{
		"usage.opencode.billing_source",
		"response.usage.opencode.billing_source",
		"message.usage.opencode.billing_source",
		"usageMetadata.opencode.billing_source",
	} {
		if src := strings.TrimSpace(gjson.GetBytes(jsonPart, path).String()); src != "" {
			*dst = src
			return
		}
	}
}

func extractPlanOverrideFromAuth(req rpcQuotaFetchRequest) string {
	if req.Attributes != nil {
		for _, k := range []string{"header:x-opencode-plan", "plan", "plan_type", "note"} {
			if tier := normalizePlanTier(req.Attributes[k]); tier != "" {
				return tier
			}
		}
	}
	if req.Metadata != nil {
		for _, k := range []string{"note", "plan", "plan_type"} {
			if tier := normalizePlanTier(stringFromMap(req.Metadata, k)); tier != "" {
				return tier
			}
		}
		if hdrs, ok := req.Metadata["headers"].(map[string]any); ok {
			if tier := normalizePlanTier(stringFromMap(hdrs, "x-opencode-plan", "X-Opencode-Plan")); tier != "" {
				return tier
			}
		}
	}
	if len(req.StorageJSON) > 0 {
		for _, path := range []string{"note", "plan", "plan_type", "headers.x-opencode-plan", "headers.X-Opencode-Plan"} {
			if tier := normalizePlanTier(gjson.GetBytes(req.StorageJSON, path).String()); tier != "" {
				return tier
			}
		}
	}
	return ""
}

func resolvePlanForAuth(req rpcQuotaFetchRequest) string {
	if override := extractPlanOverrideFromAuth(req); override != "" {
		return override
	}
	if authID := strings.TrimSpace(req.AuthID); authID != "" {
		planMu.RLock()
		cached := planByAuthID[authID]
		planMu.RUnlock()
		if cached != "" {
			return cached
		}
	}
	return normalizePlanTier(currentConfig().Plan)
}

func parseOpenCodeUsageBuckets(body []byte) ([]pluginapi.QuotaBucket, error) {
	var parsed openCodeUsageResponse
	if errUnmarshal := json.Unmarshal(body, &parsed); errUnmarshal != nil {
		return nil, fmt.Errorf("decode OpenCode Go /v1/usage response: %w", errUnmarshal)
	}
	if parsed.Usage == nil {
		return nil, fmt.Errorf("OpenCode Go /v1/usage response missing usage object")
	}

	windows := [3]struct {
		name string
		src  *openCodeUsageWindow
	}{
		{"5h", parsed.Usage.Rolling},
		{"weekly", parsed.Usage.Weekly},
		{"monthly", parsed.Usage.Monthly},
	}

	buckets := make([]pluginapi.QuotaBucket, 0, len(windows))
	for _, w := range windows {
		if w.src == nil || w.src.Percent == nil {
			return nil, fmt.Errorf("OpenCode Go /v1/usage response missing %s window or percent", w.name)
		}
		usedPct := *w.src.Percent
		rem := math.Min(math.Max(1.0-usedPct/100.0, 0), 1)
		status := strings.TrimSpace(w.src.Status)
		if strings.EqualFold(status, "rate-limited") {
			rem = 0
		}
		rem = math.Round(rem*10000) / 10000

		var desc string
		switch {
		case strings.EqualFold(status, "rate-limited"):
			desc = fmt.Sprintf("%g%% used (rate-limited)", usedPct)
		case status == "" || strings.EqualFold(status, "ok"):
			desc = fmt.Sprintf("%g%% used (%g%% remaining)", usedPct, math.Round(rem*1000)/10)
		default:
			desc = fmt.Sprintf("%g%% used (%s)", usedPct, status)
		}

		buckets = append(buckets, pluginapi.QuotaBucket{
			Window:            w.name,
			RemainingFraction: rem,
			ResetTime:         strings.TrimSpace(w.src.ResetsAt),
			Description:       desc,
		})
	}
	return buckets, nil
}

func handleQuotaDescribe(_ []byte) ([]byte, error) {
	return okEnvelope(pluginapi.QuotaDescribeResponse{
		SupportedProviders: []string{providerID, pluginID},
		DisplayName:        "OpenCode Go Allowance",
		SupportsReset:      false,
	})
}

func handleQuotaFetch(raw []byte) ([]byte, error) {
	var req rpcQuotaFetchRequest
	if len(raw) > 0 {
		if errUnmarshal := json.Unmarshal(raw, &req); errUnmarshal != nil {
			return nil, errUnmarshal
		}
	}

	token, orgID := extractAuthCredentials(req.StorageJSON, req.Attributes)
	if token == "" {
		return nil, statusError{
			code:       "unauthorized",
			message:    "OpenCode Go credential has no access token or API key",
			httpStatus: http.StatusUnauthorized,
		}
	}

	cfg := currentConfig()
	headers := http.Header{
		"Authorization": []string{"Bearer " + token},
		"Accept":        []string{"application/json"},
		"User-Agent":    []string{cfg.UserAgent},
	}
	if orgID != "" {
		headers.Set("x-opencode-org-id", orgID)
	}

	resp, errHTTP := doHostHTTP(req.HostCallbackID, http.MethodGet, cfg.InferenceBaseURL+"/v1/usage", headers, nil)
	if errHTTP != nil {
		return nil, errHTTP
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, statusError{
			code:       "upstream_error",
			message:    extractUpstreamErrorMessage(resp.StatusCode, resp.Body),
			httpStatus: resp.StatusCode,
		}
	}

	buckets, errParse := parseOpenCodeUsageBuckets(resp.Body)
	if errParse != nil {
		return nil, errParse
	}

	var sub *pluginapi.QuotaSubscription
	if tierID, planLabel := planTierAndLabel(resolvePlanForAuth(req)); tierID != "" {
		sub = &pluginapi.QuotaSubscription{
			Plan:     planLabel,
			TierName: planLabel,
			TierID:   tierID,
		}
	}

	return okEnvelope(pluginapi.QuotaFetchResponse{
		Subscription: sub,
		Groups: []pluginapi.QuotaGroup{
			{
				DisplayName: "OpenCode Go Allowance",
				Buckets:     buckets,
			},
		},
	})
}

func handleQuotaReset(_ []byte) ([]byte, error) {
	return nil, statusError{
		code:       "unsupported",
		message:    "OpenCode Go quota resets on OpenCode's schedule",
		httpStatus: http.StatusBadRequest,
	}
}
