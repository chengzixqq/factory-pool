package main

import (
	"context"
	"fmt"
	"os"
	"time"
)

const reprobeDelay = 5 * time.Second

type stormState struct {
	badCooling, badActive, goodCooling int
}

func checkStorm(ctx context.Context, m management, bad map[string]bool) (stormState, error) {
	var states stormState
	for offset := 0; ; offset += 200 {
		var page struct {
			Total int
			Items []struct{ Identity, State string }
		}
		if err := m.call(ctx, "GET", fmt.Sprintf("/admin/api/accounts?limit=200&offset=%d", offset), nil, &page); err != nil {
			return states, err
		}
		for _, a := range page.Items {
			switch {
			case bad[a.Identity] && a.State == "cooling":
				states.badCooling++
			case bad[a.Identity] && a.State == "active":
				states.badActive++
			case !bad[a.Identity] && a.State == "cooling":
				states.goodCooling++
			}
		}
		if offset+len(page.Items) >= page.Total {
			return states, nil
		}
	}
}

func exercise(ctx context.Context, o options, m management, key string, delay time.Duration, bad map[string]bool, retrySeconds int64, maxFailover int) ([]float64, map[string]int64, bool, error) {
	if o.scenario != "storm" && o.scenario != "storm-reprobe" {
		failures, samples := load(ctx, o, m.client, m.base, key, delay)
		return samples, failures, true, nil
	}

	rounds := 1
	if o.scenario == "storm-reprobe" {
		rounds = 2
	}
	bound := int64(len(bad) / (maxFailover + 1))
	var samples []float64
	total := make(map[string]int64)
	pass := rounds == 1 || len(bad) > 0
	for round := 1; round <= rounds; round++ {
		started := time.Now()
		failures, latencies := load(ctx, o, m.client, m.base, key, delay)
		samples = append(samples, latencies...)
		for kind, n := range failures {
			total[kind] += n
		}
		state, err := checkStorm(ctx, m, bad)
		if err != nil {
			return nil, nil, false, err
		}
		leaks := failures["http_429"]
		roundPass := len(latencies) > 0 && (len(failures) == 0 || len(failures) == 1 && leaks > 0) &&
			leaks <= bound && state.badCooling == len(bad) && state.goodCooling == 0 &&
			time.Since(started).Seconds() < float64(retrySeconds)
		fmt.Fprintf(os.Stderr, "storm_round=%d retry_after_s=%d status_429=%d bound=%d bad_cooling=%d/%d good_cooling=%d pass=%t\n",
			round, retrySeconds, leaks, bound, state.badCooling, len(bad), state.goodCooling, roundPass)
		pass = pass && roundPass
		if round < rounds {
			// Wait out the last 429 and the production pool's 1s expiry tick.
			if !pause(ctx, reprobeDelay+time.Second) {
				return nil, nil, false, ctx.Err()
			}
			state, err := checkStorm(ctx, m, bad)
			if err != nil {
				return nil, nil, false, err
			}
			fmt.Fprintf(os.Stderr, "between_rounds_bad_active=%d/%d good_cooling=%d\n", state.badActive, len(bad), state.goodCooling)
			pass = pass && state.badActive == len(bad) && state.goodCooling == 0
		}
	}
	return samples, total, pass, nil
}
