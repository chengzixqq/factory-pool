package pool

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"
)

func TestUpsertPreservesNewerCredentialsAndAppliesMetadata(t *testing.T) {
	for _, incomingVersion := range []int64{2, 3} {
		t.Run(fmt.Sprint(incomingVersion), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := New(testOptions())
				current := accountAt("A", time.Now())
				current.CredVersion = 3
				p.Upsert(current)
				incoming := AccountInit{
					ID: "A", Name: "renamed", Identity: "new-subject", State: Disabled,
					Cap: 7, LastError: "disabled by administrator", CredVersion: incomingVersion,
					AccessToken: "older-access", RefreshToken: "older-refresh",
					AccessExp: time.Now().Add(time.Minute), RefreshedAt: time.Now(),
				}
				p.Upsert(incoming)
				token, version, ok := p.Credentials("A")
				if !ok || version != 3 || token != "test-refresh" {
					t.Fatal("Upsert replaced an equal or newer credential generation")
				}
				s := snapshot(t, p, "A")
				if !s.AccessExp.Equal(current.AccessExp) || !s.RefreshedAt.Equal(current.RefreshedAt) {
					t.Fatal("Upsert replaced the retained generation's timestamps")
				}
				if s.Name != "renamed" || s.State != Disabled || s.Cap != 7 || s.LastError != "disabled by administrator" || p.Stats() != (Stats{Disabled: 1}) {
					t.Fatal("credential guard prevented administrative metadata updates")
				}
				if _, ok := p.FindByIdentity("subject-A"); ok {
					t.Fatal("previous identity remained indexed")
				}
				if id, ok := p.FindByIdentity("new-subject"); !ok || id != "A" {
					t.Fatal("replacement identity was not indexed")
				}
				p.SetDisabled("A", false)
				l := acquire(t, p, "")
				if l.AccessToken != "test-access" {
					t.Fatal("new leases received the superseded access token")
				}
				l.Release(0)
				incoming.CredVersion = 4
				p.Upsert(incoming)
				token, version, _ = p.Credentials("A")
				if token != "older-refresh" || version != 4 || snapshot(t, p, "A").State != Disabled {
					t.Fatal("Disabled account rejected a strictly newer credential generation")
				}
			})
		})
	}
}

func TestUpsertMetadataPreservesStaleCredentialGate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions()
		opts.QueueMax = 0
		p := New(opts)
		init := accountAt("A", time.Now())
		p.Upsert(init)
		p.Report("A", Outcome{Kind: Unauthorized})
		init.Name = "renamed"
		p.Upsert(init)
		overloaded(t, p)
		if snapshot(t, p, "A").Name != "renamed" {
			t.Fatal("metadata update was rejected")
		}
	})
}
