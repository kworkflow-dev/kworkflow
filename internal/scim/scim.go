// Package scim serves the SCIM routes that Pocket ID calls, and writes what an identity provider pushes
// into Person and Group records. A provider may push GET, POST, PUT and DELETE, for users and groups.
package scim

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

const (
	// MaxPeople is the most people one source may push. A create above it is refused.
	MaxPeople = 10000

	maxBody       = 64 << 10
	maxGroupBody  = 1 << 20 // 10,000 members at about 55 bytes each
	maxPage       = 1000
	maxName       = 256 // the CRD's limit of a name
	maxEmail      = 320 // the CRD's limit of an address
	minToken      = 32
	requestBudget = 30 * time.Second

	userSchema  = "urn:ietf:params:scim:schemas:core:2.0:User"
	listSchema  = "urn:ietf:params:scim:api:messages:2.0:ListResponse"
	errorSchema = "urn:ietf:params:scim:api:messages:2.0:Error"
)

var requests, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_scim_requests_total",
	metric.WithDescription("SCIM requests, by resource, method and outcome."))

// usersListedAt is when this server last answered a list of users, or started, as long as none has come.
// KworkflowPeoplePushStopped reads the newest in each namespace (TestTheListOfUsersIsTimed).
var usersListedAt, _ = metrics.Provider().Meter("kworkflow").Int64Gauge("kw_scim_users_listed_timestamp_seconds",
	metric.WithDescription("When this server last answered a list of users from the identity provider, or started, if none has come."))

// Handler serves /scim/v2/ for one source.
type Handler struct {
	Kube      ctrlclient.Client
	Namespace string
	// Source names the provider. It is the scim.source of each record that the handler writes.
	Source string
	// Issuer and UserPrefix make a new record's user and its oidc account: the user is UserPrefix and the
	// provider's ID of the person, and the account is Issuer, # and that ID.
	Issuer, UserPrefix string
	// TokensFile holds one token a line, each at least 32 characters long. It is read on every request, so a
	// change to the mounted Secret counts without a restart (TestTheTokens).
	TokensFile string
	Logger     *slog.Logger

	// limit is MaxPeople, except in a test that fills it.
	limit     int
	strangers httpx.Lines
}

// Routes adds the handler's route to mux.
func (h *Handler) Routes(mux *http.ServeMux) {
	usersListedAt.Record(context.Background(), time.Now().Unix())
	mux.HandleFunc("/scim/v2/", h.serve)
}

// failure is an answer that says no. outcome is its label in the metric.
type failure struct {
	status  int
	kind    string
	detail  string
	outcome string
}

func (f *failure) Error() string { return f.detail }

func invalid(format string, a ...any) *failure {
	return &failure{http.StatusBadRequest, "invalidValue", fmt.Sprintf(format, a...), "invalid"}
}

func conflict(format string, a ...any) *failure {
	return &failure{http.StatusConflict, "uniqueness", fmt.Sprintf(format, a...), "conflict"}
}

// request is what the log line of one request says.
type request struct {
	resource, method string // the labels of the metric, from a short list
	// record is the name of the record that the request changed, or read by its ID.
	record string
	// count counts the records that a list answered.
	count int
	// status is the success status, when it is not 200.
	status int
}

func (h *Handler) serve(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), requestBudget)
	defer cancel()
	r = r.WithContext(ctx)
	q := &request{resource: "other", method: "other"}
	if slices.Contains([]string{"GET", "POST", "PUT", "DELETE"}, r.Method) {
		q.method = r.Method
	}
	err := httpx.Recover(ctx, h.Logger, func() error { return h.handle(w, r, q) })
	status, outcome := cmp.Or(q.status, http.StatusOK), "ok"
	if err != nil {
		var f *failure
		if se, ok := errors.AsType[*httpx.StatusError](err); ok {
			f = &failure{se.Status, "", se.Msg, "invalid"}
		} else if !errors.As(err, &f) {
			trace.SpanFromContext(ctx).RecordError(err)
			h.Logger.ErrorContext(ctx, "scim request failed", "method", r.Method, "path", r.URL.Path, "error", err)
			w.Header().Set("Retry-After", "30")
			f = &failure{http.StatusServiceUnavailable, "", "try again later", "unavailable"}
		}
		status, outcome = f.status, f.outcome
		answer(w, f.status, map[string]any{"schemas": []string{errorSchema}, "status": strconv.Itoa(f.status), "scimType": f.kind, "detail": f.detail})
	}
	requests.Add(ctx, 1, metric.WithAttributes(attribute.String("resource", q.resource), attribute.String("method", q.method), attribute.String("outcome", outcome)))
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("scim.resource", q.resource), attribute.String("scim.outcome", outcome))
	if outcome != "unauthorized" && outcome != "no_tokens" {
		h.Logger.InfoContext(ctx, "scim request", "audit", true, "source", h.Source, "resource", q.resource, "method", q.method,
			"outcome", outcome, "status", status, "record", q.record, "count", q.count)
	}
}

func answer(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/scim+json")
	w.WriteHeader(status)
	if v != nil {
		_ = json.NewEncoder(w).Encode(v)
	}
}

func (h *Handler) handle(w http.ResponseWriter, r *http.Request, q *request) error {
	if err := h.authorize(r); err != nil {
		return err
	}
	resource, id, _ := strings.Cut(strings.Trim(strings.TrimPrefix(r.URL.Path, "/scim/v2/"), "/"), "/")
	if id != "" {
		resource += "/{id}"
	}
	allow, ok := map[string]string{"Users": "GET, POST", "Users/{id}": "PUT, DELETE", "Groups": "GET, POST", "Groups/{id}": "PUT, DELETE"}[resource]
	if !ok || strings.Contains(id, "/") {
		return &failure{http.StatusNotFound, "", "this server serves /Users and /Groups", "unsupported"}
	}
	q.resource = strings.ToLower(strings.TrimSuffix(resource, "/{id}"))
	if !slices.Contains(strings.Split(allow, ", "), r.Method) {
		w.Header().Set("Allow", allow)
		return &failure{http.StatusMethodNotAllowed, "", "this server takes " + allow + " here", "unsupported"}
	}
	if r.Method == http.MethodGet {
		// A client that asks for one person would take the first of a whole list for them.
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return &failure{http.StatusBadRequest, "invalidValue", "the query doesn't parse", "invalid"}
		}
		for name := range query {
			if strings.EqualFold(name, "filter") {
				return &failure{http.StatusBadRequest, "invalidFilter", "this server takes no filter", "unsupported"}
			}
		}
		if q.resource == "groups" {
			return h.listGroups(w, r, q)
		}
		return h.list(w, r, q)
	}
	limit := int64(maxBody)
	if q.resource == "groups" {
		limit = maxGroupBody
	}
	body, err := httpx.ReadBody(w, r, limit, &failure{http.StatusRequestEntityTooLarge, "", fmt.Sprintf("the body is over %d KiB", limit>>10), "invalid"})
	if err != nil {
		return err
	}
	return h.write(w, r, q, id, body)
}

// authorize refuses a request without one of the tokens in the tokens file. It reads no body and asks no
// API server first. A file that can't be read, and a stranger, give one log line a while each.
func (h *Handler) authorize(r *http.Request) error {
	data, err := os.ReadFile(h.TokensFile)
	if err != nil {
		h.strangers.Do("no_tokens", func() {
			h.Logger.ErrorContext(r.Context(), "read the scim tokens file", "error", err)
		})
		return &failure{http.StatusServiceUnavailable, "", "try again later", "no_tokens"}
	}
	var tokens [][]byte
	for line := range strings.Lines(string(data)) {
		if line = strings.TrimSpace(line); len(line) >= minToken {
			tokens = append(tokens, []byte(line))
		}
	}
	if httpx.Match([]byte(httpx.BearerToken(r.Header)), tokens) < 0 {
		h.strangers.Do("unauthorized", func() {
			h.Logger.InfoContext(r.Context(), "scim request without a token that the tokens file holds", "audit", true, "remote", r.RemoteAddr)
		})
		return &failure{http.StatusUnauthorized, "", "send a token of this server as a bearer token", "unauthorized"}
	}
	return nil
}

func page[T any](r *http.Request, all []T) map[string]any {
	n := len(all)
	start, _ := strconv.Atoi(cmp.Or(r.URL.Query().Get("startIndex"), "1"))
	count, err := strconv.Atoi(r.URL.Query().Get("count"))
	if err != nil || count < 0 || count > maxPage {
		count = maxPage
	}
	from := min(max(start-1, 0), n)
	out := append([]T{}, all[from:min(from+count, n)]...)
	return map[string]any{"schemas": []string{listSchema}, "totalResults": n, "startIndex": from + 1, "itemsPerPage": len(out), "Resources": out}
}

// records lists every Person of the namespace live, not from a watch that may be behind.
func (h *Handler) records(ctx context.Context) ([]v1alpha1.Person, error) {
	var l v1alpha1.PersonList
	if err := h.Kube.List(ctx, &l, ctrlclient.InNamespace(h.Namespace)); err != nil {
		return nil, err
	}
	return l.Items, nil
}

func (h *Handler) mine(p *v1alpha1.Person) bool {
	return p.Spec.SCIM != nil && p.Spec.SCIM.Source == h.Source
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request, q *request) error {
	all, err := h.records(r.Context())
	if err != nil {
		return err
	}
	all = slices.DeleteFunc(all, func(p v1alpha1.Person) bool { return !h.mine(&p) || p.Spec.SCIM.Inactive == v1alpha1.InactiveRemoved })
	slices.SortFunc(all, func(a, b v1alpha1.Person) int { return cmp.Compare(a.Name, b.Name) })
	users := make([]user, len(all))
	for i := range all {
		users[i] = h.view(&all[i])
	}
	q.count = len(users)
	answer(w, http.StatusOK, page(r, users))
	usersListedAt.Record(r.Context(), time.Now().Unix())
	return nil
}

type name struct {
	Given  string `json:"givenName,omitempty"`
	Family string `json:"familyName,omitempty"`
}

type email struct {
	Value   string `json:"value"`
	Type    string `json:"type,omitempty"`
	Primary bool   `json:"primary,omitempty"`
}

// user is a SCIM user, as Pocket ID sends and reads it.
type user struct {
	Schemas    []string `json:"schemas"`
	ID         string   `json:"id,omitempty"`
	ExternalID string   `json:"externalId,omitempty"`
	UserName   string   `json:"userName"`
	Name       *name    `json:"name,omitempty"`
	Display    string   `json:"displayName,omitempty"`
	Active     *bool    `json:"active,omitempty"`
	Emails     []email  `json:"emails,omitempty"`
}

// view is what a record says to the provider. It equals what the provider sent, or the provider writes
// the person again at each sync. An active person whose record lacks the sign-in shows an address that isn't
// primary, or an empty one, so that the provider writes them again and the sign-in comes back. A disabled
// person's list entry never changes, because Pocket ID sends a disable only when `active` differs
// (TestAMissingSignInShowsInTheList).
func (h *Handler) view(p *v1alpha1.Person) user {
	c := p.Spec.SCIM
	active := c.Inactive == ""
	u := user{Schemas: []string{userSchema}, ID: string(p.UID), ExternalID: c.ExternalID, UserName: c.UserName, Display: c.DisplayName, Active: &active}
	if c.GivenName != "" || c.FamilyName != "" {
		u.Name = &name{c.GivenName, c.FamilyName}
	}
	signedIn := !active || slices.Contains(p.Spec.Accounts, h.signIn(c.ExternalID))
	if c.Email != "" || !signedIn {
		u.Emails = []email{{c.Email, "work", signedIn}}
	}
	return u
}

// block is the scim block that a user makes. It refuses what the CRD would, so that the sender is told which
// field is wrong.
func (h *Handler) block(u user) (v1alpha1.PersonSCIM, error) {
	c := v1alpha1.PersonSCIM{Source: h.Source, ExternalID: u.ExternalID, UserName: u.UserName, DisplayName: u.Display}
	if u.Name != nil {
		c.GivenName, c.FamilyName = u.Name.Given, u.Name.Family
	}
	if u.Active != nil && !*u.Active {
		c.Inactive = v1alpha1.InactiveDisabled
	}
	if len(u.Emails) > 0 {
		c.Email = u.Emails[max(slices.IndexFunc(u.Emails, func(e email) bool { return e.Primary }), 0)].Value
	}
	if c.ExternalID == "" || c.UserName == "" && c.Inactive == "" {
		return c, invalid("externalId is required, and so is userName for a person who may get in")
	}
	// The CRD counts characters, and so does a limit that the sender can read.
	for field, value := range map[string]string{"externalId": c.ExternalID, "userName": c.UserName, "displayName": c.DisplayName, "givenName": c.GivenName, "familyName": c.FamilyName} {
		if utf8.RuneCountInString(value) > maxName {
			return c, invalid("%s is over %d characters. This server stores no more", field, maxName)
		}
	}
	if utf8.RuneCountInString(c.Email) > maxEmail {
		return c, invalid("the email is over %d characters. This server stores no more", maxEmail)
	}
	return c, nil
}

func (h *Handler) signIn(externalID string) v1alpha1.Account {
	return v1alpha1.Account{System: "oidc", ID: h.Issuer + "#" + externalID}
}

// write handles POST, PUT and DELETE. When somebody else wrote the record meanwhile, it decides again from the
// list on, up to five times (TestAWriteDecidesAgainAfterAConflict).
func (h *Handler) write(w http.ResponseWriter, r *http.Request, q *request, id string, body []byte) error {
	once := h.writeOnce
	if q.resource == "groups" {
		once = h.writeGroup
	}
	for try := 1; ; try++ {
		err := once(w, r, q, id, body)
		if try == 5 || !apierrors.IsConflict(err) && !apierrors.IsAlreadyExists(err) && !apierrors.IsNotFound(err) {
			return err
		}
	}
}

func (h *Handler) writeOnce(w http.ResponseWriter, r *http.Request, q *request, id string, body []byte) error {
	ctx := r.Context()
	var u user
	if r.Method != http.MethodDelete {
		if err := json.Unmarshal(body, &u); err != nil {
			return &failure{http.StatusBadRequest, "invalidSyntax", "the body is not a SCIM user in JSON", "invalid"}
		}
	}
	all, err := h.records(ctx)
	if err != nil {
		return err
	}
	var current *v1alpha1.Person
	if id != "" {
		i := slices.IndexFunc(all, func(p v1alpha1.Person) bool { return h.mine(&p) && string(p.UID) == id })
		if i < 0 {
			return &failure{http.StatusNotFound, "", "no such user", "not_found"}
		}
		current = &all[i]
		q.record = current.Name
	}
	if r.Method == http.MethodDelete {
		c := *current.Spec.SCIM
		c.Inactive, c.Email = v1alpha1.InactiveRemoved, ""
		if _, err := h.store(ctx, current, c); err != nil {
			return err
		}
		q.status = http.StatusNoContent
		answer(w, q.status, nil)
		return nil
	}
	c, err := h.block(u)
	if err != nil {
		return err
	}
	if current != nil && c.ExternalID != current.Spec.SCIM.ExternalID {
		return invalid("externalId can't change. Delete the user and push another")
	}
	q.status = http.StatusOK
	if r.Method == http.MethodPost {
		q.status = http.StatusCreated
		if current, err = h.forPost(ctx, all, c); err != nil {
			return err
		}
	}
	if current == nil || c.Inactive == "" {
		if err := h.clash(ctx, all, current, c); err != nil {
			return err
		}
	}
	saved, err := h.store(ctx, current, c)
	if err != nil {
		return err
	}
	q.record = saved.Name
	answer(w, q.status, h.view(saved))
	return nil
}

// forPost finds the record that a POST fills in again, or nil when the POST makes one.
func (h *Handler) forPost(ctx context.Context, all []v1alpha1.Person, c v1alpha1.PersonSCIM) (*v1alpha1.Person, error) {
	mine := 0
	for i := range all {
		if h.mine(&all[i]) {
			if all[i].Spec.SCIM.ExternalID == c.ExternalID {
				return &all[i], nil
			}
			mine++
		}
	}
	if mine >= cmp.Or(h.limit, MaxPeople) {
		h.Logger.WarnContext(ctx, "scim push refused: too many people", "audit", true, "source", h.Source, "limit", cmp.Or(h.limit, MaxPeople))
		return nil, &failure{http.StatusForbidden, "", fmt.Sprintf("this server keeps at most %d people of one source", cmp.Or(h.limit, MaxPeople)), "limit"}
	}
	return nil, nil
}

// clash refuses a push that creates a record or lets somebody in, and would leave a second record with this person's identity or
// sign-in, or give a new record the user of one that exists. Nobody could sign in with either of two such records
// (TestAPushForSomebodyWithARecordIsRefused).
func (h *Handler) clash(ctx context.Context, all []v1alpha1.Person, current *v1alpha1.Person, c v1alpha1.PersonSCIM) error {
	account := h.signIn(c.ExternalID)
	user := h.UserPrefix + c.ExternalID
	for i := range all {
		other := &all[i]
		if current != nil && other.UID == current.UID {
			continue
		}
		same := h.mine(other) && other.Spec.SCIM.ExternalID == c.ExternalID
		if same || slices.Contains(other.Spec.Accounts, account) || current == nil && string(other.Spec.User) == user {
			pushed := people.NameFor(user)
			if current != nil {
				pushed = current.Name
			}
			h.Logger.WarnContext(ctx, "scim push refused: a record of this person exists", "audit", true, "source", h.Source, "record", other.Name, "pushed", pushed)
			return conflict("another record of this server has this person's identity, sign-in or name. An operator hands it over with scim.source and scim.externalID")
		}
	}
	return nil
}

// store makes the record of a new person, or writes the whole scim block of an existing one with a merge patch
// that fails when somebody else wrote the record since it was read. It adds the person's oidc account when an active
// person lacks it, and changes nothing else.
func (h *Handler) store(ctx context.Context, current *v1alpha1.Person, c v1alpha1.PersonSCIM) (*v1alpha1.Person, error) {
	account := h.signIn(c.ExternalID)
	var err error
	var saved *v1alpha1.Person
	switch {
	case current == nil:
		user := h.UserPrefix + c.ExternalID
		saved = &v1alpha1.Person{Namespace: h.Namespace, Name: people.NameFor(user),
			Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(user), Accounts: []v1alpha1.Account{account}, SCIM: &c}}
		err = h.Kube.Create(ctx, saved)
	case *current.Spec.SCIM == c && (c.Inactive != "" || slices.Contains(current.Spec.Accounts, account)):
		return current, nil
	default:
		saved = current.DeepCopy()
		saved.Spec.SCIM = &c
		if c.Inactive == "" && !slices.Contains(saved.Spec.Accounts, account) {
			saved.Spec.Accounts = append(saved.Spec.Accounts, account)
		}
		err = h.Kube.Patch(ctx, saved, ctrlclient.MergeFromWithOptions(current, ctrlclient.MergeFromWithOptimisticLock{}))
	}
	if apierrors.IsInvalid(err) {
		return nil, h.refused(ctx, err, "person", saved.Name)
	}
	return saved, err
}

// refused tells the provider which fields of a pushed record the API server refused, and not their values: a
// field's own error can quote one, an address for example. The policy's message names none.
func (h *Handler) refused(ctx context.Context, err error, kind, record string) error {
	var fields []string
	if status, ok := err.(apierrors.APIStatus); ok && status.Status().Details != nil {
		for _, cause := range status.Status().Details.Causes {
			if cause.Field != "" {
				fields = append(fields, cause.Field)
			}
		}
	}
	reason := err.Error()
	if len(fields) > 0 {
		reason = "Fields: " + strings.Join(fields, ", ")
	}
	h.Logger.WarnContext(ctx, "the API server refused a pushed record", "audit", true, "source", h.Source, "kind", kind, "record", record, "reason", reason)
	return invalid("the API server refused the %s. %s", kind, reason)
}
