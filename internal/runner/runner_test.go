package runner

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/zonemeen/kitebox/internal/wire"
)

func client(t *testing.T) (wire.RunnerClient, string) {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	l := bufconn.Listen(1 << 20)
	s := grpc.NewServer()
	wire.RegisterRunnerServer(s, New("sandbox", root))
	go s.Serve(l)
	c, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return l.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(); s.Stop(); root.Close() })
	return wire.NewRunnerClient(c), dir
}

func TestBoundedReplayAndExit(t *testing.T) {
	c, dir := client(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	r := &wire.Command{Id: "one", Argv: []string{"sh", "-c", "echo once >> marker; head -c 400000 /dev/zero; echo done >&2; exit 7"}, Timeout: 5}
	for range 2 {
		if _, err := c.Start(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	for {
		x, err := c.Status(ctx, &wire.Key{Id: r.Id})
		if err != nil {
			t.Fatal(err)
		}
		if x.State == "exited" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	data, err := os.ReadFile(filepath.Join(dir, "marker"))
	if err != nil || string(data) != "once\n" {
		t.Fatal("replayed command", err)
	}
	r.Argv = []string{"different"}
	if _, err = c.Start(ctx, r); status.Code(err) != codes.AlreadyExists {
		t.Fatal("duplicate id accepted", err)
	}
	sub, err := c.Follow(ctx, &wire.Cursor{Id: r.Id})
	if err != nil {
		t.Fatal(err)
	}
	first, err := sub.Recv()
	if err != nil || first.Stream != "gap" || first.Seq == 0 {
		t.Fatal("gap not reported", err)
	}
	after := first.Seq
	total, stderr := 0, false
	for {
		e, err := sub.Recv()
		if err != nil || e.Seq != after+1 {
			t.Fatal("stream sequence", err)
		}
		after = e.Seq
		total += len(e.Data)
		if e.Stream == "stderr" {
			stderr = true
		}
		if e.Result != nil {
			if e.Result.GetExitCode() != 7 || !stderr || total > maxOutput {
				t.Fatal("unexpected output", total, stderr, e.Result)
			}
			break
		}
	}
	resume, err := c.Follow(ctx, &wire.Cursor{Id: r.Id, After: after - 1})
	if err != nil {
		t.Fatal(err)
	}
	if e, err := resume.Recv(); err != nil || e.Stream != "result" {
		t.Fatal("resume", err)
	}
}

func TestCancelBeforeStart(t *testing.T) {
	c, dir := client(t)
	ctx := t.Context()
	key := &wire.Key{Id: "early"}
	for range 2 {
		res, err := c.Cancel(ctx, key)
		if err != nil || res.State != "canceled" {
			t.Fatal("cancel", res, err)
		}
	}
	res, err := c.Start(ctx, &wire.Command{Id: key.Id, Argv: []string{"touch", "marker"}, Timeout: 5})
	if err != nil || res.State != "canceled" {
		t.Fatal("late dispatch", res, err)
	}
	stream, err := c.Follow(ctx, &wire.Cursor{Id: key.Id})
	if err != nil {
		t.Fatal(err)
	}
	if e, err := stream.Recv(); err != nil || e.GetResult().GetState() != "canceled" {
		t.Fatal("missing cancellation result", e, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "marker")); !os.IsNotExist(err) {
		t.Fatal("late start ran the command")
	}
}

func TestStopProcess(t *testing.T) {
	c, _ := client(t)
	for _, state := range []string{"timed_out", "canceled"} {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		_, err := c.Start(ctx, &wire.Command{Id: state, Argv: []string{"sh", "-c", "sleep 30 & wait"}, Timeout: 1})
		if err != nil {
			t.Fatal(err)
		}
		if state == "canceled" {
			if _, err = c.Cancel(ctx, &wire.Key{Id: state}); err != nil {
				t.Fatal(err)
			}
		}
		events, err := c.Follow(ctx, &wire.Cursor{Id: state})
		if err != nil {
			t.Fatal(err)
		}
		e, err := events.Recv()
		if err != nil || e.GetResult().GetState() != state {
			t.Fatal(err, e)
		}
	}
}

func TestRootAndAtomicUpload(t *testing.T) {
	c, dir := client(t)
	ctx := t.Context()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "file"), []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	write := func(name string, data []byte) error {
		up, err := c.Write(ctx)
		if err != nil {
			return err
		}
		if err = up.Send(&wire.Chunk{Path: name}); err != nil {
			return err
		}
		if err = up.Send(&wire.Chunk{Data: data}); err != nil && err != io.EOF {
			return err
		}
		_, err = up.CloseAndRecv()
		return err
	}
	for _, path := range []string{"../file", "/file", "link/file"} {
		if err := write(path, []byte("invalid")); err == nil {
			t.Fatal("unexpected write", path)
		}
		r, err := c.Read(ctx, &wire.Key{Id: path})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = r.Recv(); err == nil {
			t.Fatal("unexpected read", path)
		}
	}
	data := bytes.Repeat([]byte{0, 1, 2}, 80000)
	if err := write("nested/binary", data); err != nil {
		t.Fatal(err)
	}
	cctx, stop := context.WithCancel(ctx)
	up, err := c.Write(cctx)
	if err != nil {
		t.Fatal(err)
	}
	up.Send(&wire.Chunk{Path: "nested/binary"})
	up.Send(&wire.Chunk{Data: []byte("partial")})
	stop()
	if _, err = up.CloseAndRecv(); err == nil {
		t.Fatal("canceled upload published")
	}
	r, err := c.Read(ctx, &wire.Key{Id: "nested/binary"})
	if err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	for {
		chunk, err := r.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got.Write(chunk.Data)
	}
	if !bytes.Equal(got.Bytes(), data) {
		t.Fatal("partial replacement")
	}
	if _, err = c.Remove(ctx, &wire.Key{Id: "nested/binary"}); err != nil {
		t.Fatal(err)
	}
}
