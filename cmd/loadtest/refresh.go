package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"
)

// The first App has released the store. Leave it offline until even the
// latest imported token enters the lead window, then verify the fixture.
func waitForLead(ctx context.Context, db *sql.DB, lead time.Duration, accounts int) error {
	var lastExp int64
	if err := db.QueryRowContext(ctx, "SELECT max(access_exp) FROM accounts").Scan(&lastExp); err != nil {
		return errors.New("restart expiry lookup failed")
	}
	offline := time.Now()
	if !pause(ctx, time.Until(time.Unix(lastExp, 0).Add(-lead))) {
		return ctx.Err()
	}
	var due, expired, rotated int
	now := time.Now()
	err := db.QueryRowContext(ctx, `SELECT count(CASE WHEN access_exp <= ? THEN 1 END),
		count(CASE WHEN access_exp <= ? THEN 1 END), count(CASE WHEN cred_version > 1 THEN 1 END)
		FROM accounts`, now.Add(lead).Unix(), now.Unix()).Scan(&due, &expired, &rotated)
	if err != nil || due != accounts || rotated != 0 || expired != 0 {
		return errors.New("restart requires all original tokens live and inside the refresh lead window")
	}
	fmt.Fprintf(os.Stderr, "offline_s=%.3f restart_in_lead=%d restart_expired=%d rotated_before_restart=%d\n", time.Since(offline).Seconds(), due, expired, rotated)
	return nil
}

type refreshCycles struct {
	minVersion, afterFirstPeak int
}

func sampleAccounts(ctx context.Context, db *sql.DB, r *result, cycles *refreshCycles, measureRefresh bool, started time.Time) error {
	// Only metadata is read on the independent read-only connection. In
	// expiry and restart the version and backlog come from the same snapshot.
	query := `SELECT count(CASE WHEN access_exp <= ? THEN 1 END),
		count(CASE WHEN state = 'needs_login' THEN 1 END)`
	if measureRefresh {
		query += ", min(cred_version), count(CASE WHEN cred_version > 1 THEN 1 END)"
	}
	query += " FROM accounts"
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var expired, login, refreshed, intervalPeak int
	dest := []any{&expired, &login}
	if measureRefresh {
		dest = append(dest, &cycles.minVersion, &refreshed)
	}
	nextReport := started.Add(time.Second)
	for {
		err := db.QueryRowContext(ctx, query, time.Now().Unix()).Scan(dest...)
		if ctx.Err() != nil {
			break
		}
		if err != nil {
			return errors.New("account sampling failed")
		}
		r.RefreshBacklogPeak = max(r.RefreshBacklogPeak, expired)
		r.NeedsLogin = max(r.NeedsLogin, login)
		if measureRefresh {
			if cycles.minVersion >= 2 {
				cycles.afterFirstPeak = max(cycles.afterFirstPeak, expired)
			}
			intervalPeak = max(intervalPeak, expired)
			now := time.Now()
			if !now.Before(nextReport) {
				fmt.Fprintf(os.Stderr, "elapsed_s=%.3f backlog_interval_peak=%d min_cred_version=%d refreshed_accounts=%d\n",
					now.Sub(started).Seconds(), intervalPeak, cycles.minVersion, refreshed)
				intervalPeak = 0
				nextReport = nextReport.Add(time.Second)
			}
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			break
		}
	}
	if measureRefresh {
		fmt.Fprintf(os.Stderr, "last_interval_peak=%d post_first_backlog_peak=%d min_cred_version=%d\n", intervalPeak, cycles.afterFirstPeak, cycles.minVersion)
	}
	return nil
}
