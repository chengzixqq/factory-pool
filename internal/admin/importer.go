package admin

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"factorypool/internal/pool"
	"factorypool/internal/refresh"
	"factorypool/internal/store"
	"factorypool/internal/vault"
)

type ImportResult struct {
	Line      int    `json:"line"`
	AccountID string `json:"account_id"`
	Name      string `json:"name"`
	Replaced  bool   `json:"replaced"`
	Error     string `json:"error"`
}

type importEntry struct {
	RefreshToken string  `json:"refresh_token"`
	Name         *string `json:"name"`
	line         int
	invalid      bool
}

// newID is shared by account admission and member creation.
func newID() string {
	var data [16]byte
	rand.Read(data[:])
	return hex.EncodeToString(data[:])
}

func parseImport(text string) ([]importEntry, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return []importEntry{}, nil
	}
	if strings.HasPrefix(text, "[") {
		var raw []json.RawMessage
		if json.Unmarshal([]byte(text), &raw) != nil {
			return nil, errors.New("invalid import array")
		}
		if len(raw) > 500 {
			return nil, errors.New("单次最多导入 500 条")
		}
		entries := make([]importEntry, len(raw))
		for i, item := range raw {
			entries[i].invalid = json.Unmarshal(item, &entries[i]) != nil || entries[i].RefreshToken == ""
			entries[i].line = i + 1
		}
		return entries, nil
	}
	// A complete object can span multiple lines, including a copied auth.json.
	if strings.HasPrefix(text, "{") && json.Valid([]byte(text)) {
		var entry importEntry
		entry.invalid = json.Unmarshal([]byte(text), &entry) != nil || entry.RefreshToken == ""
		entry.line = 1
		return []importEntry{entry}, nil
	}
	entries := make([]importEntry, 0)
	for i, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		entry := importEntry{RefreshToken: line, line: i + 1}
		if strings.HasPrefix(line, "{") {
			entry.RefreshToken = ""
			entry.invalid = json.Unmarshal([]byte(line), &entry) != nil || entry.RefreshToken == ""
		}
		entries = append(entries, entry)
		if len(entries) > 500 {
			return nil, errors.New("单次最多导入 500 条")
		}
	}
	return entries, nil
}

func (a *API) Import(ctx context.Context, text string) []ImportResult {
	a.d.Store.Audit("admin", "accounts.import", "")
	// Retain physical line numbers when the input is a line-oriented format.
	prefixLines := 0
	trimmed := strings.TrimLeft(text, " \t\r\n")
	if !strings.HasPrefix(trimmed, "[") && !(strings.HasPrefix(trimmed, "{") && json.Valid([]byte(strings.TrimSpace(text)))) {
		prefixLines = strings.Count(text[:len(text)-len(trimmed)], "\n")
	}
	entries, err := parseImport(text)
	if err != nil {
		return []ImportResult{{Line: 1, Error: err.Error()}}
	}
	results := make([]ImportResult, len(entries))
	var wg sync.WaitGroup
	var storeFailed atomic.Bool
	jobs := make(chan int)
	for range min(4, len(entries)) {
		wg.Go(func() {
			for i := range jobs {
				entry := entries[i]
				result := a.rotateAndAdopt(ctx, entry, &storeFailed)
				result.Line = entry.line + prefixLines
				results[i] = result
			}
		})
	}
	firstLine := make(map[string]int, len(entries))
	for i, entry := range entries {
		line := entry.line + prefixLines
		if entry.invalid {
			results[i] = ImportResult{Line: line, Error: "无效的导入条目"}
		} else if first, seen := firstLine[entry.RefreshToken]; seen {
			results[i] = ImportResult{Line: line, Error: fmt.Sprintf("与第 %d 行重复", first)}
		} else {
			firstLine[entry.RefreshToken] = line
			jobs <- i
		}
	}
	close(jobs)
	wg.Wait()
	return results
}

func (a *API) rotateAndAdopt(ctx context.Context, entry importEntry, storeFailed *atomic.Bool) ImportResult {
	select {
	case a.importSlots <- struct{}{}:
		defer func() { <-a.importSlots }()
	case <-ctx.Done():
		return ImportResult{Error: "导入已取消"}
	}
	// A worker may have reported a storage failure while this one waited.
	if storeFailed.Load() {
		return ImportResult{Error: "存储不可用，导入中止，该令牌未使用，可重新提交"}
	}
	// Both select cases can be ready. Only detach a rotation once admitted.
	if ctx.Err() != nil {
		return ImportResult{Error: "导入已取消"}
	}
	rotateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	ts, err := a.d.OAuth.Refresh(rotateCtx, entry.RefreshToken)
	cancel()
	if err != nil {
		var uncertain *refresh.UncertainError
		if errors.As(err, &uncertain) {
			return ImportResult{Error: "续期结果不确定，该令牌可能已失效，请重新登录"}
		}
		return ImportResult{Error: "续期验证失败"}
	}
	return a.adopt(ctx, ts, entry.Name, entry.RefreshToken, storeFailed)
}

func (a *API) probe(ctx context.Context, access string) string {
	url := a.d.Upstream().ModelsURL
	if url == "" {
		return ""
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "验证失败: 请求失败"
	}
	req.Header.Set("Authorization", "Bearer "+access)
	resp, err := a.d.HTTP.Do(req)
	if err != nil {
		return "验证失败: 请求失败"
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Sprintf("验证失败: %d", resp.StatusCode)
	}
	return ""
}

// adopt retains a successfully rotated pair even when its probe fails or its
// caller cancels. Only encrypted credentials cross the store boundary.
func (a *API) adopt(ctx context.Context, ts refresh.TokenSet, explicitName *string, original string, storeFailed *atomic.Bool) ImportResult {
	lastError := a.probe(context.WithoutCancel(ctx), ts.Access)
	state := pool.Active
	if lastError != "" {
		state = pool.Disabled
	}
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	identity := ts.Identity
	if identity == "" {
		identity = "fp:" + vault.Digest(original)[:16]
	}
	id, replaced := a.d.Pool.FindByIdentity(identity)
	if !replaced {
		id = newID()
	}
	if explicitName != nil && *explicitName == "" {
		explicitName = nil
	}
	var name string
	if explicitName != nil {
		name = *explicitName
	}
	if !replaced && name == "" {
		name = ts.Email
		if name == "" {
			name = "account-" + id[:8]
		}
	}
	result := ImportResult{AccountID: id, Name: name, Replaced: replaced, Error: lastError}
	now := time.Now()
	row := store.AccountRow{ID: id, Identity: identity, Name: name, State: state.String(), LastError: lastError, Cred: refresh.SealCred(a.d.Vault, id, ts.Access, ts.Refresh), CredVersion: 1, AccessExp: ts.Expires.Unix(), RefreshedAt: now.Unix(), CreatedAt: now.Unix()}
	if replaced {
		current, err := a.d.Store.LoadAccount(persistCtx, id)
		if err != nil {
			storeFailed.Store(true)
			result.Error = "保存账号凭据失败，该令牌已失效，请重新登录"
			return result
		}
		row.Concurrency = current.Concurrency
		if explicitName == nil {
			row.Name, result.Name = current.Name, current.Name
		}
		saved, err := saveImportedCred(persistCtx, a.d.Store, a.d.Pool, a.d.Vault, row)
		if err != nil {
			storeFailed.Store(true)
			result.Error = "保存账号凭据失败，该令牌已失效，请重新登录"
			return result
		}
		row.CredVersion = saved.CredVersion
		if err := a.d.Store.PatchAccount(persistCtx, id, store.AccountPatch{Name: explicitName, State: &row.State, LastError: &row.LastError}); err != nil {
			storeFailed.Store(true)
			row.Name, result.Name = current.Name, current.Name
			result.Error = "保存账号状态失败"
		}
	} else if err := a.d.Store.InsertAccount(persistCtx, row); err != nil {
		storeFailed.Store(true)
		result.Error = "保存账号凭据失败，该令牌已失效，请重新登录"
		return result
	}
	expires, err := publishImportedCred(persistCtx, a.d.Store, a.d.Pool, a.d.Vault, pool.AccountInit{ID: id, Name: row.Name, Identity: identity, State: state, Cap: row.Concurrency, AccessToken: ts.Access, RefreshToken: ts.Refresh, AccessExp: ts.Expires, RefreshedAt: now, CredVersion: row.CredVersion, LastError: lastError})
	if err != nil {
		storeFailed.Store(true)
		result.Error = "核验账号凭据失败"
	} else {
		delete(a.names, id)
	}
	a.d.Refresher.Schedule(id, expires)
	return result
}

func publishImportedCred(ctx context.Context, s refresh.CredStore, p *pool.Pool, v *vault.Vault, init pool.AccountInit) (time.Time, error) {
	// Read back the committed winner before publication. Upsert atomically
	// preserves a newer live generation, including an unpersisted rotation.
	row, err := s.LoadAccount(ctx, init.ID)
	if err != nil {
		return init.AccessExp, err
	}
	init.AccessToken, init.RefreshToken, err = refresh.OpenCred(v, init.ID, row.Cred)
	if err != nil {
		return init.AccessExp, err
	}
	init.CredVersion = row.CredVersion
	init.AccessExp = time.Unix(row.AccessExp, 0)
	init.RefreshedAt = time.Unix(row.RefreshedAt, 0)
	p.Upsert(init)
	snapshot, ok := p.Get(init.ID)
	if !ok {
		return init.AccessExp, store.ErrNotFound
	}
	return snapshot.AccessExp, nil
}

func saveImportedCred(ctx context.Context, s refresh.CredStore, p *pool.Pool, v *vault.Vault, row store.AccountRow) (store.AccountRow, error) {
	access, token, err := refresh.OpenCred(v, row.ID, row.Cred)
	if err != nil {
		return store.AccountRow{}, err
	}
	for {
		current, err := s.LoadAccount(ctx, row.ID)
		if err != nil {
			return store.AccountRow{}, err
		}
		_, liveVersion, ok := p.Credentials(row.ID)
		if !ok {
			return store.AccountRow{}, store.ErrNotFound
		}
		version := max(current.CredVersion, liveVersion)
		if version == math.MaxInt64 {
			return store.AccountRow{}, errors.New("credential version exhausted")
		}
		row.CredVersion = version + 1
		if err := s.SaveCred(ctx, row.ID, row.Cred, row.CredVersion, row.AccessExp, row.RefreshedAt); err != nil {
			return store.AccountRow{}, err
		}
		saved, err := s.LoadAccount(ctx, row.ID)
		if err != nil {
			return store.AccountRow{}, err
		}
		matched := bytes.Equal(saved.Cred, row.Cred)
		if !matched {
			// The refresher can reseal the imported pair while adopting a winner.
			a, rt, err := refresh.OpenCred(v, row.ID, saved.Cred)
			if err != nil {
				return store.AccountRow{}, err
			}
			matched = a == access && rt == token
		}
		_, liveVersion, ok = p.Credentials(row.ID)
		if !ok {
			return store.AccountRow{}, store.ErrNotFound
		}
		if matched && saved.CredVersion >= row.CredVersion && saved.CredVersion > liveVersion {
			return saved, nil
		}
		// SaveCred returns nil on a version-guard rejection. Retry above both
		// durable and provisionally published generations before admission.
		if err := ctx.Err(); err != nil {
			return store.AccountRow{}, err
		}
	}
}
