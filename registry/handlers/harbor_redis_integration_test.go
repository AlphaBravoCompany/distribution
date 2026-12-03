package handlers

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/distribution/distribution/v3/configuration"
	"github.com/distribution/distribution/v3/internal/dcontext"
)

func TestHarborRedisACLIntegration(t *testing.T) {
	server, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server is unavailable")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	configFile := filepath.Join(t.TempDir(), "redis.conf")
	redisConfig := fmt.Sprintf("bind 127.0.0.1\nport %d\nsave \"\"\nappendonly no\nuser default off\nuser harbor on >synthetic-password ~* +@all\n", port)
	if err := os.WriteFile(configFile, []byte(redisConfig), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(server, configFile)
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	input := fmt.Sprintf("version: 0.1\nstorage:\n  filesystem:\n    rootdirectory: /tmp\nredis:\n  addr: 127.0.0.1:%d\n  username: harbor\n  password: synthetic-password\n  db: 1\n", port)
	cfg, err := configuration.Parse(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	app := &App{Context: dcontext.Background()}
	app.configureRedis(cfg)
	t.Cleanup(func() { _ = app.redis.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	for {
		err = app.redis.Set(ctx, "harbor-acl-probe", "ok", 0).Err()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("Redis ACL set failed: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	value, err := app.redis.Get(ctx, "harbor-acl-probe").Result()
	if err != nil || value != "ok" {
		t.Fatalf("Redis ACL get: value=%q err=%v", value, err)
	}
}
