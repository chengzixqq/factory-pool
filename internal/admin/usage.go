package admin

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"factorypool/internal/store"
)

type usageView struct {
	Key        string `json:"key"`
	Requests   int64  `json:"requests"`
	Errors     int64  `json:"errors"`
	Input      int64  `json:"input"`
	Output     int64  `json:"output"`
	CacheRead  int64  `json:"cache_read"`
	CacheWrite int64  `json:"cache_write"`
}

func parseTime(value string) (int64, error) {
	if value == "" {
		return 0, nil
	}
	if n, err := strconv.ParseInt(value, 10, 64); err == nil && n >= 0 {
		return n, nil
	}
	for _, layout := range []string{time.RFC3339, time.DateOnly} {
		if t, err := time.Parse(layout, value); err == nil {
			return t.Unix(), nil
		}
	}
	return 0, errors.New("invalid time bound")
}
func (a *API) usage(w http.ResponseWriter, r *http.Request) {
	group := r.URL.Query().Get("group_by")
	if group == "" {
		group = "day"
	}
	switch group {
	case "day", "member", "account", "model":
	default:
		writeError(w, 400, "invalid usage grouping")
		return
	}
	from, err := parseTime(r.URL.Query().Get("from"))
	if err != nil {
		writeError(w, 400, "invalid usage start")
		return
	}
	to, err := parseTime(r.URL.Query().Get("to"))
	if err != nil || (from != 0 && to != 0 && from >= to) {
		writeError(w, 400, "invalid usage end")
		return
	}
	rows, err := a.d.Store.QueryUsage(r.Context(), store.UsageQuery{GroupBy: group, From: from, To: to})
	if err != nil {
		storeError(w, err)
		return
	}
	items := make([]usageView, len(rows))
	for i, row := range rows {
		items[i] = usageView{row.Key, row.Requests, row.Errors, row.Input, row.Output, row.CacheRead, row.CacheWrite}
	}
	writeJSON(w, 200, items)
}
func (a *API) audit(w http.ResponseWriter, r *http.Request) {
	limit, err := intQuery(r, "limit", 50, 200)
	if err != nil {
		writeError(w, 400, "invalid audit limit")
		return
	}
	rows, err := a.d.Store.ListAudit(r.Context(), limit)
	if err != nil {
		storeError(w, err)
		return
	}
	type auditView struct {
		ID     int64  `json:"id"`
		At     int64  `json:"at"`
		Actor  string `json:"actor"`
		Action string `json:"action"`
		Target string `json:"target"`
	}
	items := make([]auditView, len(rows))
	for i, row := range rows {
		items[i] = auditView{row.ID, row.At, row.Actor, row.Action, row.Target}
	}
	writeJSON(w, 200, items)
}
