package admin

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"factorypool/internal/pool"
	"factorypool/internal/refresh"
	"factorypool/internal/store"
)

type accountView struct {
	ID            string  `json:"id"`
	Name          string  `json:"name"`
	Identity      string  `json:"identity"`
	State         string  `json:"state"`
	LastError     string  `json:"last_error"`
	Concurrency   int     `json:"concurrency"`
	Inflight      int     `json:"inflight"`
	AccessExp     int64   `json:"access_exp"`
	CooldownUntil int64   `json:"cooldown_until"`
	RefreshedAt   int64   `json:"refreshed_at"`
	RecentTokens  float64 `json:"recent_tokens"`
}

func unix(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}
func viewAccount(s pool.Snapshot) accountView {
	lastError := s.LastError
	if s.State == pool.Active {
		lastError = ""
	}
	return accountView{ID: s.ID, Name: s.Name, Identity: s.Identity, State: s.State.String(), LastError: lastError, Concurrency: s.Cap, Inflight: s.Inflight, AccessExp: unix(s.AccessExp), CooldownUntil: unix(s.CooldownUntil), RefreshedAt: unix(s.RefreshedAt), RecentTokens: s.RecentTokens}
}
func (a *API) accounts(w http.ResponseWriter, r *http.Request) {
	limit, err := intQuery(r, "limit", 50, 200)
	if err != nil || limit == 0 {
		writeError(w, 400, "invalid account limit")
		return
	}
	offset, err := intQuery(r, "offset", 0, 0)
	if err != nil {
		writeError(w, 400, "invalid account offset")
		return
	}
	state := r.URL.Query().Get("state")
	switch state {
	case "", "active", "cooling", "needs_login", "disabled":
	default:
		writeError(w, 400, "invalid account state")
		return
	}
	snapshots, total := a.listAccounts(pool.ListFilter{State: state, Query: r.URL.Query().Get("q"), Offset: offset, Limit: limit})
	items := make([]accountView, len(snapshots))
	for i, s := range snapshots {
		items[i] = viewAccount(s)
	}
	writeJSON(w, 200, map[string]any{"items": items, "total": total})
}

func (a *API) listAccounts(filter pool.ListFilter) ([]pool.Snapshot, int) {
	a.writeMu.RLock()
	defer a.writeMu.RUnlock()
	if len(a.names) == 0 {
		return a.d.Pool.List(filter)
	}
	rows, _ := a.d.Pool.List(pool.ListFilter{State: filter.State})
	query := strings.ToLower(filter.Query)
	items := rows[:0]
	for _, row := range rows {
		if name, ok := a.names[row.ID]; ok {
			row.Name = name
		}
		if query == "" || strings.Contains(strings.ToLower(row.Name), query) || strings.Contains(strings.ToLower(row.Identity), query) || strings.Contains(strings.ToLower(row.ID), query) {
			items = append(items, row)
		}
	}
	slices.SortFunc(items, func(a, b pool.Snapshot) int {
		if order := strings.Compare(a.Name, b.Name); order != 0 {
			return order
		}
		return strings.Compare(a.ID, b.ID)
	})
	total := len(items)
	start := min(filter.Offset, total)
	return items[start : start+min(filter.Limit, total-start)], total
}
func (a *API) importAccounts(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Text string `json:"text"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	writeJSON(w, 200, a.Import(r.Context(), body.Text))
}
func (a *API) disableAccount(w http.ResponseWriter, r *http.Request) { a.setDisabled(w, r, true) }
func (a *API) enableAccount(w http.ResponseWriter, r *http.Request)  { a.setDisabled(w, r, false) }
func (a *API) setDisabled(w http.ResponseWriter, r *http.Request, disabled bool) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	id := r.PathValue("id")
	snapshot, ok := a.d.Pool.Get(id)
	if !ok {
		writeError(w, 404, "account not found")
		return
	}
	state, lastError := snapshot.State.String(), snapshot.LastError
	if disabled {
		state = "disabled"
		if snapshot.State == pool.NeedsLogin || snapshot.DisabledNeedsLogin {
			state = "disabled_needs_login"
		}
	} else if snapshot.State == pool.Disabled {
		if snapshot.DisabledNeedsLogin {
			state = "needs_login"
			if lastError == "" {
				lastError = "凭据不可用"
			}
		} else {
			state, lastError = "active", ""
		}
	}
	if err := a.d.Store.PatchAccount(r.Context(), id, store.AccountPatch{State: &state, LastError: &lastError}); err != nil {
		storeError(w, err)
		return
	}
	a.d.Pool.SetDisabled(id, disabled)
	writeJSON(w, 200, map[string]bool{"ok": true})
}
func (a *API) patchAccount(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name        *string `json:"name"`
		Concurrency *int    `json:"concurrency"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	if body.Concurrency != nil && *body.Concurrency < 0 {
		writeError(w, 400, "concurrency must be nonnegative")
		return
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	id := r.PathValue("id")
	if err := a.d.Store.PatchAccount(r.Context(), id, store.AccountPatch{Name: body.Name, Concurrency: body.Concurrency}); err != nil {
		storeError(w, err)
		return
	}
	if body.Name != nil {
		a.names[id] = *body.Name
	}
	if body.Concurrency != nil {
		a.d.Pool.SetCap(id, *body.Concurrency)
	}
	writeJSON(w, 200, map[string]bool{"ok": true})
}
func (a *API) deleteAccount(w http.ResponseWriter, r *http.Request) {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	id := r.PathValue("id")
	if err := a.d.Store.DeleteAccount(r.Context(), id); err != nil {
		storeError(w, err)
		return
	}
	a.d.Pool.Remove(id)
	a.d.Refresher.Forget(id)
	delete(a.names, id)
	writeJSON(w, 200, map[string]bool{"ok": true})
}
func (a *API) refreshAccount(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, ok := a.d.Pool.Get(id); !ok {
		writeError(w, 404, "account not found")
		return
	}
	if err := a.d.Refresher.RefreshNow(r.Context(), id); err != nil {
		if errors.Is(err, refresh.ErrNoRefreshToken) {
			writeError(w, 409, "本地刷新凭据不可用，请重新导入账号")
			return
		}
		writeError(w, 502, "account refresh failed")
		return
	}
	writeJSON(w, 200, map[string]bool{"ok": true})
}
