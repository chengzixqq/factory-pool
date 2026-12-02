package admin

import (
	"encoding/json"
	"net/http"

	"factorypool/internal/config"
	"factorypool/internal/store"
)

type modelView struct {
	Alias    string `json:"alias"`
	Upstream string `json:"upstream"`
	Listed   bool   `json:"listed"`
}

func modelsView(rows []store.ModelRow) []modelView {
	result := make([]modelView, len(rows))
	for i, row := range rows {
		result[i] = modelView{row.Alias, row.Upstream, row.Listed}
	}
	return result
}
func (a *API) getModels(w http.ResponseWriter, r *http.Request) {
	rows, err := a.d.Store.LoadModels(r.Context())
	if err != nil {
		storeError(w, err)
		return
	}
	writeJSON(w, 200, modelsView(rows))
}
func (a *API) putModels(w http.ResponseWriter, r *http.Request) {
	var input []modelView
	if !decodeBody(w, r, &input) {
		return
	}
	rows := make([]store.ModelRow, len(input))
	seen := make(map[string]bool, len(input))
	for i, row := range input {
		if row.Alias == "" || row.Upstream == "" || seen[row.Alias] {
			writeError(w, 400, "model aliases must be unique and model identifiers nonempty")
			return
		}
		seen[row.Alias] = true
		rows[i] = store.ModelRow{Alias: row.Alias, Upstream: row.Upstream, Listed: row.Listed}
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if err := a.d.Store.ReplaceModels(r.Context(), rows); err != nil {
		storeError(w, err)
		return
	}
	a.d.SetModels(rows)
	writeJSON(w, 200, modelsView(rows))
}
func (a *API) getUpstream(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, a.d.Upstream()) }
func (a *API) putUpstream(w http.ResponseWriter, r *http.Request) {
	up := config.DefaultUpstream()
	if !decodeBody(w, r, &up) {
		return
	}
	if up.Validate() != nil {
		writeError(w, 400, "invalid upstream configuration")
		return
	}
	data, err := json.Marshal(up)
	if err != nil {
		writeError(w, 400, "invalid upstream configuration")
		return
	}
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	if err := a.d.Store.PutSetting(r.Context(), "upstream", string(data)); err != nil {
		storeError(w, err)
		return
	}
	a.d.SetUpstream(up)
	writeJSON(w, 200, up)
}
