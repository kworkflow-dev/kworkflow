package scim

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// MaxMembers is the most members that a pushed group may have, as the CRD allows.
const MaxMembers = 10000

const (
	groupSchema = "urn:ietf:params:scim:schemas:core:2.0:Group"
	maxMemberID = 64 // a UID is 36 characters
)

type member struct {
	Value string `json:"value"`
}

// group is a SCIM group. Its members are the IDs that this server gave the users, and it sends them back as
// they came, in their order, so that Pocket ID finds no difference (TestPocketIDSyncsGroups).
type group struct {
	Schemas    []string `json:"schemas"`
	ID         string   `json:"id,omitempty"`
	ExternalID string   `json:"externalId,omitempty"`
	Display    string   `json:"displayName"`
	Members    []member `json:"members"`
}

// groups lists the pushed Groups of this source live, with the name that their source and externalID give. The
// readers ignore a pushed Group with another name, so a push does too. A hand-made Group is never listed
// (TestAPushLeavesAHandMadeGroupAlone).
func (h *Handler) groups(ctx context.Context) ([]v1alpha1.Group, error) {
	var l v1alpha1.GroupList
	if err := h.Kube.List(ctx, &l, ctrlclient.InNamespace(h.Namespace)); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(l.Items, func(g v1alpha1.Group) bool {
		return g.Spec.SCIM == nil || g.Spec.SCIM.Source != h.Source || g.Name != people.GroupName(g.Spec.SCIM.Source, g.Spec.SCIM.ExternalID)
	}), nil
}

func viewGroup(g *v1alpha1.Group) group {
	members := make([]member, len(g.Spec.SCIM.Members))
	for i, m := range g.Spec.SCIM.Members {
		members[i] = member{string(m)}
	}
	return group{Schemas: []string{groupSchema}, ID: string(g.UID), ExternalID: g.Spec.SCIM.ExternalID, Display: g.Spec.SCIM.DisplayName, Members: members}
}

func (h *Handler) listGroups(w http.ResponseWriter, r *http.Request, q *request) error {
	all, err := h.groups(r.Context())
	if err != nil {
		return err
	}
	slices.SortFunc(all, func(a, b v1alpha1.Group) int { return cmp.Compare(a.Name, b.Name) })
	out := make([]group, len(all))
	for i := range all {
		out[i] = viewGroup(&all[i])
	}
	q.count = len(out)
	answer(w, http.StatusOK, page(r, out))
	return nil
}

// groupSpec is the spec that g makes. It refuses what the CRD would, so that the provider hears which field is wrong.
func (h *Handler) groupSpec(g group) (v1alpha1.GroupSCIM, error) {
	s := v1alpha1.GroupSCIM{Source: h.Source, ExternalID: g.ExternalID, DisplayName: g.Display}
	switch {
	case g.ExternalID == "" || g.Display == "":
		return s, invalid("externalId and displayName are required")
	case utf8.RuneCountInString(g.ExternalID) > maxName || utf8.RuneCountInString(g.Display) > maxName:
		return s, invalid("externalId and displayName are over %d characters. This server stores no more", maxName)
	case g.Display != strings.TrimSpace(g.Display) || strings.ContainsFunc(g.Display, func(r rune) bool { return r < ' ' || r == 0x7f }):
		return s, invalid("displayName can't have control characters or start or end with white space. Rename the group at the provider")
	case len(g.Members) > MaxMembers:
		return s, invalid("the group has %d members. This server stores at most %d in a group", len(g.Members), MaxMembers)
	}
	seen := map[string]bool{}
	for _, m := range g.Members {
		if m.Value == "" || len(m.Value) > maxMemberID {
			return s, invalid("a member's value must be the ID of a user, at most %d characters", maxMemberID)
		}
		if seen[m.Value] {
			return s, invalid("the group lists a member twice. Send each member once")
		}
		seen[m.Value] = true
		s.Members = append(s.Members, types.UID(m.Value))
	}
	return s, nil
}

// writeGroup handles POST, PUT and DELETE of a group, as writeOnce does for a user. A member that no Person of
// this source has is kept and sent back, and counts for nobody, so that the rest of the group counts and
// the provider finds no difference. A PUT that this server won't store deletes the Group and answers the refusal, so
// that nobody keeps the rights of a name that the provider no longer gives it
// (TestAPutThatCannotBeStoredDeletesTheGroup).
func (h *Handler) writeGroup(w http.ResponseWriter, r *http.Request, q *request, id string, body []byte) error {
	ctx := r.Context()
	var spec v1alpha1.GroupSCIM
	var refusal error
	if r.Method != http.MethodDelete {
		var g group
		if err := json.Unmarshal(body, &g); err != nil {
			return &failure{http.StatusBadRequest, "invalidSyntax", "the body is not a SCIM group in JSON", "invalid"}
		}
		if spec, refusal = h.groupSpec(g); refusal != nil && r.Method == http.MethodPost {
			return refusal
		}
	}
	all, err := h.groups(ctx)
	if err != nil {
		return err
	}
	var current *v1alpha1.Group
	if id != "" {
		i := slices.IndexFunc(all, func(g v1alpha1.Group) bool { return string(g.UID) == id })
		if i < 0 {
			return &failure{http.StatusNotFound, "", "no such group", "not_found"}
		}
		current = &all[i]
		q.record = current.Name
	}
	if r.Method == http.MethodDelete {
		if err := h.Kube.Delete(ctx, current, ctrlclient.Preconditions{UID: &current.UID}); err != nil {
			return err
		}
		q.status = http.StatusNoContent
		answer(w, q.status, nil)
		return nil
	}
	if current != nil && spec.ExternalID != current.Spec.SCIM.ExternalID {
		return invalid("externalId can't change. Delete the group and push another")
	}
	if refusal != nil {
		return h.refuseAndDelete(ctx, current, refusal)
	}
	q.status = http.StatusOK
	if r.Method == http.MethodPost {
		q.status = http.StatusCreated
		current = nil
		if i := slices.IndexFunc(all, func(g v1alpha1.Group) bool { return g.Spec.SCIM.ExternalID == spec.ExternalID }); i >= 0 {
			current = &all[i]
		}
	}
	if current == nil && len(all) >= cmp.Or(h.limit, MaxPeople) {
		h.Logger.WarnContext(ctx, "scim push refused: too many groups", "audit", true, "source", h.Source, "limit", cmp.Or(h.limit, MaxPeople))
		return &failure{http.StatusForbidden, "", fmt.Sprintf("this server keeps at most %d groups of one source", cmp.Or(h.limit, MaxPeople)), "limit"}
	}
	name := people.GroupName(h.Source, spec.ExternalID)
	if current == nil || current.Spec.SCIM.DisplayName != spec.DisplayName {
		for i := range all {
			if all[i].Spec.SCIM.DisplayName == spec.DisplayName && all[i].Name != name && all[i].DeletionTimestamp == nil {
				h.Logger.WarnContext(ctx, "scim push refused: another group has this name", "audit", true, "source", h.Source, "record", name, "other", all[i].Name)
				taken := conflict("another group of this source has this name, and two groups with one name stand for nobody. Rename one at the provider")
				if r.Method == http.MethodPut {
					return h.refuseAndDelete(ctx, current, taken)
				}
				return taken
			}
		}
	}
	if n, err := h.unknownIn(ctx, spec.Members); err != nil {
		return err
	} else if n > 0 {
		h.Logger.WarnContext(ctx, "scim group has members that count for nobody", "audit", true, "source", h.Source, "record", name, "members", n)
	}
	saved, err := h.storeGroup(ctx, current, spec)
	if err != nil {
		return err
	}
	q.record = saved.Name
	answer(w, q.status, viewGroup(saved))
	return nil
}

// refuseAndDelete deletes the group that a PUT refused, with its UID as precondition, and answers the refusal.
func (h *Handler) refuseAndDelete(ctx context.Context, current *v1alpha1.Group, refusal error) error {
	if err := h.Kube.Delete(ctx, current, ctrlclient.Preconditions{UID: &current.UID}); err != nil {
		return err
	}
	h.Logger.WarnContext(ctx, "scim group refused and deleted", "audit", true, "source", h.Source, "record", current.Name, "reason", refusal.Error())
	return refusal
}

// unknownIn counts the members that no Person of this source has as its UID.
func (h *Handler) unknownIn(ctx context.Context, members []types.UID) (int, error) {
	all, err := h.records(ctx)
	if err != nil {
		return 0, err
	}
	known := map[types.UID]bool{}
	for i := range all {
		known[all[i].UID] = h.mine(&all[i])
	}
	return len(slices.DeleteFunc(slices.Clone(members), func(m types.UID) bool { return known[m] })), nil
}

// storeGroup creates a group, or changes its name and members with a merge patch that fails when somebody else
// wrote it since it was read.
func (h *Handler) storeGroup(ctx context.Context, current *v1alpha1.Group, spec v1alpha1.GroupSCIM) (*v1alpha1.Group, error) {
	var err error
	var saved *v1alpha1.Group
	switch {
	case current == nil:
		saved = &v1alpha1.Group{Namespace: h.Namespace, Name: people.GroupName(h.Source, spec.ExternalID), Spec: v1alpha1.GroupSpec{SCIM: &spec}}
		err = h.Kube.Create(ctx, saved)
	case current.Spec.SCIM.DisplayName == spec.DisplayName && slices.Equal(current.Spec.SCIM.Members, spec.Members):
		return current, nil
	default:
		saved = current.DeepCopy()
		saved.Spec.SCIM = &spec
		err = h.Kube.Patch(ctx, saved, ctrlclient.MergeFromWithOptions(current, ctrlclient.MergeFromWithOptimisticLock{}))
	}
	if apierrors.IsInvalid(err) {
		return nil, h.refused(ctx, err, "group", saved.Name)
	}
	return saved, err
}
