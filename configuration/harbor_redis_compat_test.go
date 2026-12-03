package configuration

import (
	"strings"
	"testing"
)

func TestHarborRedisCompatibility(t *testing.T) {
	cases := []struct {
		name, redis, want string
		fail              bool
	}{
		{"legacy", "addr: harbor-redis:6379\n  db: 1", "harbor-redis:6379", false},
		{"modern", "addrs: [redis-new:6379]", "redis-new:6379", false},
		{"modern-precedence", "addr: old:6379\n  addrs: [new:6379]", "new:6379", false},
		{"tls-fails-closed", "addr: redis:6379\n  enableTLS: true", "", true},
		{"sentinel-fails-closed", "addr: redis:26379\n  sentinelMasterSet: mymaster", "", true},
		{"multiple-addresses-fail-closed", "addr: redis-1:6379,redis-2:6379", "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := "version: 0.1\nstorage:\n  filesystem:\n    rootdirectory: /tmp\nredis:\n  " + tc.redis + "\n"
			cfg, err := Parse(strings.NewReader(input))
			if tc.fail {
				if err == nil {
					t.Fatal("expected unsupported configuration error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(cfg.Redis.Options.Addrs) != 1 || cfg.Redis.Options.Addrs[0] != tc.want {
				t.Fatalf("unexpected addrs: %v", cfg.Redis.Options.Addrs)
			}
		})
	}
}

func TestHarborRedisLegacyEnvironmentOverride(t *testing.T) {
	t.Setenv("REGISTRY_REDIS_ADDR", "override:6379")
	t.Setenv("REGISTRY_REDIS_PASSWORD", "from-secret")
	input := "version: 0.1\nstorage:\n  filesystem:\n    rootdirectory: /tmp\nredis:\n  addr: old:6379\n"
	cfg, err := Parse(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Redis.Options.Addrs) != 1 || cfg.Redis.Options.Addrs[0] != "override:6379" || cfg.Redis.Options.Password != "from-secret" {
		t.Fatal("legacy Redis environment overrides were not applied")
	}
}
