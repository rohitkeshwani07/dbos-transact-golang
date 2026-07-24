// Package testinfra provides helpers that spin up ephemeral Redis and Postgres
// instances for flowengine integration tests. Redis is launched as a local
// redis-server subprocess; Postgres is launched as a throwaway Docker
// container. If the required binaries or images are unavailable, the helpers
// skip the calling test rather than failing it.
package testinfra

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("freePort: %v", err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

// StartRedis launches a dedicated redis-server on a free port and returns its
// address. The server is killed when the test finishes. The test is skipped if
// redis-server is not on PATH.
func StartRedis(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("redis-server"); err != nil {
		t.Skip("redis-server not found on PATH; skipping Redis integration test")
	}
	port := freePort(t)
	cmd := exec.Command("redis-server",
		"--port", strconv.Itoa(port),
		"--save", "",
		"--appendonly", "no",
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("StartRedis: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	for {
		if err := rdb.Ping(ctx).Err(); err == nil {
			return addr
		}
		select {
		case <-ctx.Done():
			t.Fatalf("StartRedis: server did not become ready")
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// StartPostgres launches a throwaway postgres:16-alpine container and returns a
// DSN once it is accepting connections. The container is removed when the test
// finishes. The test is skipped if Docker is unavailable.
func StartPostgres(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not found on PATH; skipping Postgres integration test")
	}
	port := freePort(t)
	const image = "postgres:16-alpine"
	run := exec.Command("docker", "run", "-d", "--rm",
		"-e", "POSTGRES_PASSWORD=flowpw",
		"-e", "POSTGRES_DB=flowtest",
		"-p", fmt.Sprintf("127.0.0.1:%d:5432", port),
		image,
	)
	var out, errBuf bytes.Buffer
	run.Stdout = &out
	run.Stderr = &errBuf
	if err := run.Run(); err != nil {
		t.Skipf("could not start postgres container (%v): %s", err, errBuf.String())
	}
	id := strings.TrimSpace(out.String())
	t.Cleanup(func() {
		_ = exec.Command("docker", "rm", "-f", id).Run()
	})

	dsn := fmt.Sprintf("postgres://postgres:flowpw@127.0.0.1:%d/flowtest?sslmode=disable", port)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for {
		pool, err := pgxpool.New(ctx, dsn)
		if err == nil {
			pingErr := pool.Ping(ctx)
			pool.Close()
			if pingErr == nil {
				return dsn
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("StartPostgres: container did not become ready")
		case <-time.After(250 * time.Millisecond):
		}
	}
}
