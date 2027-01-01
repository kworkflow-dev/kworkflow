package gateway

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
)

// ingress says how a source's deliveries are authenticated and read. Neither step does
// I/O, so the accept deadline covers everything that can block.
type ingress struct {
	// secret is nil for a source with no shared secret.
	secret *v1alpha1.SecretRef
	// key turns a Secret value into a key. Nil takes the value as it is.
	key  func(value []byte) ([]byte, error)
	auth auth
	// parse reads an authenticated delivery. caller is the Kubernetes identity that sent
	// it, or empty when the delivery proved a shared secret.
	parse func(h http.Header, body []byte, caller string) (Event, error)
}

// auth checks a delivery against the source's secret keys.
type auth func(h http.Header, keys [][]byte, body []byte) error

// sourceKind says how a route's sources take deliveries. A route serves one kind, so a
// source of another kind is not found there.
type sourceKind func(src *v1alpha1.EventSource) (ingress, error)

// errBadToken refuses a bearer token. A token that is not a shared secret may still be a
// Kubernetes identity allowed to send.
var errBadToken = httpx.Error(http.StatusUnauthorized, "bad token")

// bearer accepts a bearer token that is one of the keys.
func bearer(h http.Header, keys [][]byte, _ []byte) error {
	if httpx.Match([]byte(httpx.BearerToken(h)), keys) < 0 {
		return errBadToken
	}
	return nil
}

// signature accepts a body whose HMAC-SHA256 under one of the keys is in header.
func signature(header string) auth {
	return func(h http.Header, keys [][]byte, body []byte) error {
		given, err := hex.DecodeString(strings.TrimPrefix(h.Get(header), "sha256="))
		if err != nil {
			return httpx.Error(http.StatusUnauthorized, "bad signature")
		}
		macs := make([][]byte, len(keys))
		for i, key := range keys {
			mac := hmac.New(sha256.New, key)
			mac.Write(body)
			macs[i] = mac.Sum(nil)
		}
		if httpx.Match(given, macs) < 0 {
			return httpx.Error(http.StatusUnauthorized, "bad signature")
		}
		return nil
	}
}

// standardWebhookKey reads a Secret value as Standard Webhooks specifies: a value with the
// whsec_ prefix is base64 after it, and any other value is the key as it is.
func standardWebhookKey(value []byte) ([]byte, error) {
	encoded, ok := bytes.CutPrefix(value, []byte("whsec_"))
	if !ok {
		return value, nil
	}
	key, err := base64.StdEncoding.DecodeString(string(encoded))
	if err != nil {
		return nil, errors.New("value after whsec_ is not base64")
	}
	if len(key) == 0 {
		return nil, errors.New("value after whsec_ is empty")
	}
	return key, nil
}

// standardWebhook accepts a delivery signed as Standard Webhooks specifies: the signature
// covers the webhook-id and webhook-timestamp headers and the body, and the timestamp must
// be within five minutes of now.
func standardWebhook(h http.Header, keys [][]byte, body []byte) error {
	err := standardwebhooks.ErrNoMatchingSignature
	for _, key := range keys {
		wh, keyErr := standardwebhooks.NewWebhookRaw(key)
		if keyErr != nil {
			return keyErr
		}
		if err = wh.Verify(body, h); err == nil {
			return nil
		}
	}
	if errors.Is(err, standardwebhooks.ErrInvalidHeaders) {
		err = standardwebhooks.ErrInvalidHeaders
	}
	return httpx.Error(http.StatusUnauthorized, err.Error())
}

// webhookProfile holds what differs between webhook senders.
type webhookProfile struct {
	key  func(value []byte) ([]byte, error)
	auth auth
	// parse reads a delivery to the source named source, as namespace/name.
	parse func(source string, h http.Header, body []byte) (Event, error)
}

var webhookProfiles = map[v1alpha1.WebhookProfile]webhookProfile{
	v1alpha1.ProfileGitHub:       {auth: signature("X-Hub-Signature-256"), parse: githubEvent},
	v1alpha1.ProfileGenericHMAC:  {key: standardWebhookKey, auth: standardWebhook, parse: standardWebhookEvent},
	v1alpha1.ProfileAlertmanager: {auth: bearer, parse: alertmanagerEvent},
}

func webhookSource(src *v1alpha1.EventSource) (ingress, error) {
	wh := src.Spec.Webhook
	if wh == nil {
		return ingress{}, httpx.Error(http.StatusNotFound, "not a webhook source")
	}
	profile, ok := webhookProfiles[wh.Profile]
	if !ok {
		return ingress{}, fmt.Errorf("unknown webhook profile %q", wh.Profile)
	}
	source := src.Namespace + "/" + src.Name
	return ingress{secret: wh.SecretRef, key: profile.key, auth: profile.auth, parse: func(h http.Header, body []byte, _ string) (Event, error) {
		return profile.parse(source, h, body)
	}}, nil
}

// githubEventShapes holds, for the GitHub events it names, the top-level keys every body of
// that event has and the keys none has. TestGitHubWebhookPayloadsPassOnlyAsTheirOwnEvent
// checks it against GitHub's webhook schemas.
var githubEventShapes = map[string]struct{ has, lacks []string }{
	"check_run":                   {has: []string{"check_run"}, lacks: []string{"deployment_status"}},
	"check_suite":                 {has: []string{"check_suite"}},
	"commit_comment":              {has: []string{"comment"}, lacks: []string{"issue", "pull_request", "discussion", "workflow_run"}},
	"create":                      {has: []string{"ref", "ref_type", "master_branch"}},
	"delete":                      {has: []string{"ref", "ref_type"}, lacks: []string{"master_branch"}},
	"deployment":                  {has: []string{"deployment"}, lacks: []string{"deployment_status", "workflow_job", "deployment_callback_url"}},
	"deployment_status":           {has: []string{"deployment_status"}},
	"discussion":                  {has: []string{"discussion"}, lacks: []string{"comment"}},
	"discussion_comment":          {has: []string{"discussion", "comment"}},
	"issue_comment":               {has: []string{"issue", "comment"}},
	"issues":                      {has: []string{"issue"}, lacks: []string{"comment", "related_issue"}},
	"label":                       {has: []string{"label"}, lacks: []string{"issue", "pull_request", "discussion"}},
	"merge_group":                 {has: []string{"merge_group"}},
	"milestone":                   {has: []string{"milestone"}, lacks: []string{"issue", "pull_request"}},
	"pull_request":                {has: []string{"pull_request", "number"}},
	"pull_request_review":         {has: []string{"pull_request", "review"}},
	"pull_request_review_comment": {has: []string{"pull_request", "comment"}},
	"pull_request_review_thread":  {has: []string{"pull_request", "thread"}},
	"push":                        {has: []string{"ref", "commits"}},
	"release":                     {has: []string{"release"}},
	"status":                      {has: []string{"sha", "state", "context"}},
	"workflow_dispatch":           {has: []string{"inputs", "workflow"}},
	"workflow_job":                {has: []string{"workflow_job"}},
	"workflow_run":                {has: []string{"workflow_run", "workflow"}, lacks: []string{"deployment"}},
}

// githubEvent reads a GitHub delivery. GitHub signs the body and no header, so the ID is a
// hash of the body, and X-GitHub-Event must agree with the body's shape.
func githubEvent(source string, h http.Header, body []byte) (Event, error) {
	var fields map[string]any
	if err := json.Unmarshal(body, &fields); err != nil {
		return Event{}, httpx.Error(http.StatusBadRequest, "body is not a JSON object")
	}
	kind := h.Get("X-GitHub-Event")
	if kind == "" {
		return Event{}, httpx.Error(http.StatusBadRequest, "missing X-GitHub-Event")
	}
	present := func(key string) bool { _, ok := fields[key]; return ok }
	absent := func(key string) bool { return !present(key) }
	if shape, ok := githubEventShapes[kind]; ok && (slices.ContainsFunc(shape.has, absent) || slices.ContainsFunc(shape.lacks, present)) {
		return Event{}, httpx.Error(http.StatusBadRequest, "X-GitHub-Event "+kind+" does not match the body")
	}
	typ := kind
	if action, ok := fields["action"].(string); ok {
		typ += "." + action
	}
	sum := sha256.Sum256(body)
	ev := Event{ID: hex.EncodeToString(sum[:]), Source: source, Type: typ, Data: fields}
	if sender, ok := fields["sender"].(map[string]any); ok {
		if login, _ := sender["login"].(string); login != "" {
			ev.Initiator, ev.InitiatorSystem = login, engine.SystemGitHub
			ev.InitiatorAccounts = engine.AccountIDs(map[string]string{engine.GitHubIDAccount: engine.GitHubID(sender["id"])})
		}
	}
	return ev, nil
}

// standardWebhookEvent reads a Standard Webhooks delivery. Its ID is the signed webhook-id.
func standardWebhookEvent(source string, h http.Header, body []byte) (Event, error) {
	var data any
	if err := json.Unmarshal(body, &data); err != nil {
		return Event{}, httpx.Error(http.StatusBadRequest, "body is not JSON")
	}
	fields, _ := data.(map[string]any)
	typ, _ := fields["type"].(string)
	initiator, _ := fields["initiator"].(string)
	return Event{ID: h.Get(standardwebhooks.HeaderWebhookID), Source: source, Type: typ, Initiator: initiator, Data: data}, nil
}

// alertmanagerNotification is the part of Alertmanager's webhook body that names the event.
type alertmanagerNotification struct {
	Status   string `json:"status"`
	GroupKey string `json:"groupKey"`
	Alerts   []struct {
		Status      string `json:"status"`
		Fingerprint string `json:"fingerprint"`
		StartsAt    string `json:"startsAt"`
	} `json:"alerts"`
}

// alertmanagerEvent reads one notification for one alert group. Alertmanager sends no
// delivery ID, so the ID is a hash of the group, its status and the alerts in that status:
// a repeat of an unchanged group is a duplicate, and an alert joining or leaving, a group
// resolving or an alert firing again is a new event. With send_resolved, a resolved alert
// stays in the next notification of a group that still fires, so the ID leaves it out then
// rather than one repeat_interval later, when Alertmanager drops it. The externalURL is not
// in the ID, so two replicas of an HA pair that both notify send one event.
func alertmanagerEvent(source string, _ http.Header, body []byte) (Event, error) {
	var n alertmanagerNotification
	var data any
	if json.Unmarshal(body, &n) != nil || json.Unmarshal(body, &data) != nil {
		return Event{}, httpx.Error(http.StatusBadRequest, "body is not an Alertmanager notification")
	}
	if n.GroupKey == "" || (n.Status != "firing" && n.Status != "resolved") {
		return Event{}, httpx.Error(http.StatusBadRequest, "groupKey and a status of firing or resolved are required")
	}
	alerts := []string{}
	for _, a := range n.Alerts {
		if a.Status == n.Status {
			alerts = append(alerts, a.Fingerprint+"@"+a.StartsAt)
		}
	}
	slices.Sort(alerts)
	key, _ := json.Marshal([]any{n.GroupKey, n.Status, alerts})
	sum := sha256.Sum256(key)
	return Event{
		ID:      hex.EncodeToString(sum[:]),
		Source:  source,
		Type:    "alertmanager." + n.Status,
		Subject: n.GroupKey,
		Data:    data,
	}, nil
}

// cloudEvent is the structured CloudEvents JSON form.
type cloudEvent struct {
	SpecVersion string  `json:"specversion"`
	ID          string  `json:"id"`
	Source      string  `json:"source"`
	Type        string  `json:"type"`
	Subject     string  `json:"subject"`
	Initiator   string  `json:"initiator"`
	Data        any     `json:"data"`
	DataBase64  *string `json:"data_base64"`
}

func directSource(src *v1alpha1.EventSource) (ingress, error) {
	if src.Spec.Direct == nil {
		return ingress{}, httpx.Error(http.StatusNotFound, "not a direct source")
	}
	return ingress{secret: src.Spec.Direct.SecretRef, auth: bearer, parse: directEvent}, nil
}

// directEvent reads a CloudEvent. A Kubernetes caller is authenticated, so it names the
// initiator, whatever the body says.
func directEvent(_ http.Header, body []byte, caller string) (Event, error) {
	ev, err := parseCloudEvent(body)
	if caller != "" {
		ev.Initiator, ev.InitiatorSystem = caller, engine.SystemKubernetes
	}
	return ev, err
}

func parseCloudEvent(body []byte) (Event, error) {
	var ce cloudEvent
	if err := json.Unmarshal(body, &ce); err != nil {
		return Event{}, httpx.Error(http.StatusBadRequest, "body is not a CloudEvent")
	}
	return ce.event()
}

func (ce cloudEvent) event() (Event, error) {
	if ce.ID == "" || ce.Source == "" || ce.Type == "" {
		return Event{}, httpx.Error(http.StatusBadRequest, "id, source and type are required")
	}
	data := ce.Data
	if ce.DataBase64 != nil {
		if data != nil {
			return Event{}, httpx.Error(http.StatusBadRequest, "data and data_base64 are both set")
		}
		raw, err := base64.StdEncoding.DecodeString(*ce.DataBase64)
		if err != nil {
			return Event{}, httpx.Error(http.StatusBadRequest, "data_base64 is not base64")
		}
		if !utf8.Valid(raw) {
			return Event{}, httpx.Error(http.StatusBadRequest, "data_base64 is not UTF-8 text, and event.data can't hold other bytes")
		}
		data = messageData(raw)
	}
	return Event{
		// CloudEvents identity is source + id.
		ID:        ce.Source + "\x00" + ce.ID,
		Source:    ce.Source,
		Type:      ce.Type,
		Subject:   ce.Subject,
		Initiator: ce.Initiator,
		Data:      data,
	}, nil
}
