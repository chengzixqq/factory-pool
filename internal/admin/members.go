package admin

import (
	"net/http"
	"time"

	"factorypool/internal/store"
	"factorypool/internal/vault"
)

type memberView struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Prefix      string `json:"prefix"`
	RPM         int    `json:"rpm"`
	Concurrency int    `json:"concurrency"`
	Enabled     bool   `json:"enabled"`
	CreatedAt   int64  `json:"created_at"`
}

func viewMember(row store.MemberRow) memberView {
	return memberView{ID: row.ID, Name: row.Name, Prefix: row.Prefix, RPM: row.RPM, Concurrency: row.Concurrency, Enabled: row.Enabled, CreatedAt: row.CreatedAt}
}
func (a *API) listMembers(w http.ResponseWriter, r *http.Request) {
	rows, err := a.d.Store.LoadMembers(r.Context())
	if err != nil {
		storeError(w, err)
		return
	}
	items := make([]memberView, len(rows))
	for i, row := range rows {
		items[i] = viewMember(row)
	}
	writeJSON(w, 200, items)
}
func (a *API) member(r *http.Request) (store.MemberRow, error) {
	rows, err := a.d.Store.LoadMembers(r.Context())
	if err != nil {
		return store.MemberRow{}, err
	}
	for _, row := range rows {
		if row.ID == r.PathValue("id") {
			return row, nil
		}
	}
	return store.MemberRow{}, store.ErrNotFound
}
func (a *API) getMember(w http.ResponseWriter, r *http.Request) {
	row, err := a.member(r)
	if err != nil {
		storeError(w, err)
		return
	}
	writeJSON(w, 200, viewMember(row))
}
func (a *API) createMember(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name        string `json:"name"`
		RPM         int    `json:"rpm"`
		Concurrency int    `json:"concurrency"`
		Enabled     *bool  `json:"enabled"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	if body.RPM < 0 || body.Concurrency < 0 {
		writeError(w, 400, "member limits must be nonnegative")
		return
	}
	key, digest, prefix := vault.NewMemberKey()
	row := store.MemberRow{ID: newID(), Name: body.Name, Digest: digest, Prefix: prefix, RPM: body.RPM, Concurrency: body.Concurrency, Enabled: true, CreatedAt: time.Now().Unix()}
	if body.Enabled != nil {
		row.Enabled = *body.Enabled
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if err := a.d.Store.InsertMember(r.Context(), row); err != nil {
		storeError(w, err)
		return
	}
	a.d.Members.Upsert(row)
	writeJSON(w, 201, struct {
		memberView
		Key string `json:"key"`
	}{viewMember(row), key})
}
func (a *API) patchMember(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name        *string `json:"name"`
		RPM         *int    `json:"rpm"`
		Concurrency *int    `json:"concurrency"`
		Enabled     *bool   `json:"enabled"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	if (body.RPM != nil && *body.RPM < 0) || (body.Concurrency != nil && *body.Concurrency < 0) {
		writeError(w, 400, "member limits must be nonnegative")
		return
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	row, err := a.member(r)
	if err != nil {
		storeError(w, err)
		return
	}
	if err := a.d.Store.PatchMember(r.Context(), row.ID, store.MemberPatch{Name: body.Name, RPM: body.RPM, Concurrency: body.Concurrency, Enabled: body.Enabled}); err != nil {
		storeError(w, err)
		return
	}
	if body.Name != nil {
		row.Name = *body.Name
	}
	if body.RPM != nil {
		row.RPM = *body.RPM
	}
	if body.Concurrency != nil {
		row.Concurrency = *body.Concurrency
	}
	if body.Enabled != nil {
		row.Enabled = *body.Enabled
	}
	a.d.Members.Upsert(row)
	writeJSON(w, 200, viewMember(row))
}
func (a *API) deleteMember(w http.ResponseWriter, r *http.Request) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	id := r.PathValue("id")
	if err := a.d.Store.DeleteMember(r.Context(), id); err != nil {
		storeError(w, err)
		return
	}
	a.d.Members.Remove(id)
	writeJSON(w, 200, map[string]bool{"ok": true})
}
