// kitebox-runner runs inside the sandbox. It never needs host runtime credentials.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/zonemeen/kitebox/internal/runner"
	"github.com/zonemeen/kitebox/internal/wire"
)

const socket = "/tmp/kitebox.sock"

func verifyHosted() error {
	release, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil || !strings.HasSuffix(strings.TrimSpace(string(release)), "-gvisor") {
		return errors.New("hosted sandbox requires a gVisor kernel")
	}
	links, err := net.Interfaces()
	if err != nil || len(links) != 1 || links[0].Flags&net.FlagLoopback == 0 {
		return errors.New("hosted sandbox requires loopback-only networking")
	}
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	if len(args) == 3 && args[0] == "init-volume" {
		uid, uerr := strconv.Atoi(args[1])
		gid, gerr := strconv.Atoi(args[2])
		if uerr != nil || gerr != nil || uid <= 0 || gid <= 0 {
			return errors.New("invalid volume owner")
		}
		return os.Chown("/work", uid, gid)
	}
	if len(args) == 1 {
		switch args[0] {
		case "--version", "-version":
			fmt.Println(wire.Version)
			return nil
		case "verify-hosted":
			return verifyHosted()
		case "connect":
			conn, err := net.Dial("unix", socket)
			if err != nil {
				return err
			}
			defer conn.Close()
			go func() { _, _ = io.Copy(conn, os.Stdin); conn.Close() }()
			_, err = io.Copy(os.Stdout, conn)
			return err
		case "init-volume":
			return os.Chown("/work", 65532, 65532)
		}
	}
	if len(args) >= 2 && args[0] == "hosted" {
		if err := verifyHosted(); err != nil {
			return err
		}
		args[0] = "local"
	}
	if len(args) < 2 || (args[0] != "local" && args[0] != "tls") {
		return errors.New("expected local|tls and sandbox id")
	}
	if os.Getpid() == 1 {
		return supervise()
	}
	if len(args) == 2 {
		args = append(args, "/work")
	}
	var launch wire.Launch
	env := args[3:]
	if len(env) > 0 {
		if raw, ok := strings.CutPrefix(env[0], "--launch="); ok {
			if err := json.Unmarshal([]byte(raw), &launch); err != nil {
				return err
			}
			env = env[1:]
		}
	}
	// exec.Command resolves argv[0] against the Runner's PATH before setting Cmd.Env.
	for _, arg := range env {
		if value, ok := strings.CutPrefix(arg, "PATH="); ok {
			if err := os.Setenv("PATH", value); err != nil {
				return err
			}
		}
	}
	root, err := os.OpenRoot(args[2])
	if err != nil {
		return err
	}
	defer root.Close()
	network, addr := "unix", socket
	// Bound queued uploads on the shared Docker exec pipe. A growing gRPC
	// window can otherwise queue megabytes ahead of renewals and cancellation.
	var opts []grpc.ServerOption
	if args[0] == "local" {
		opts = append(opts, grpc.StaticStreamWindowSize(256<<10), grpc.StaticConnWindowSize(1<<20))
	}
	if args[0] == "tls" {
		cert, err := tls.LoadX509KeyPair("/identity/server.crt", "/identity/server.key")
		if err != nil {
			return err
		}
		ca, err := os.ReadFile("/identity/clients.crt")
		if err != nil {
			return err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(ca) {
			return errors.New("invalid client CA")
		}
		opts = append(opts, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13})))
		network, addr = "tcp", ":8443"
	}
	l, err := net.Listen(network, addr)
	if err != nil {
		return err
	}
	defer l.Close()
	s := grpc.NewServer(opts...)
	r := runner.New(args[1], root, env...)
	if err := r.ConfigureLimit(launch.ExecutionLimit); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if len(launch.VerifyKey) > 0 {
		if err := r.ArmLease(launch.ExpiresAt, launch.VerifyKey, stop); err != nil {
			return err
		}
	}
	wait := r.StartServices(ctx, launch.Services)
	wire.RegisterRunnerServer(s, r)
	go func() { <-ctx.Done(); s.Stop() }()
	err = s.Serve(l)
	stop()
	wait()
	return err
}

// In containers without an init, PID 1 adopts orphaned descendants. Keep its
// wait loop separate so it can never consume an exec.Cmd's exit status.
func supervise() error {
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGTERM, os.Interrupt)
	child, err := os.StartProcess("/proc/self/exe", os.Args, &os.ProcAttr{
		Files: []*os.File{os.Stdin, os.Stdout, os.Stderr},
	})
	if err != nil {
		return err
	}
	go func() {
		for sig := range signals {
			_ = child.Signal(sig)
		}
	}()
	for {
		var status syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &status, 0, nil)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return err
		}
		if pid == child.Pid {
			if status.Signaled() {
				os.Exit(128 + int(status.Signal()))
			}
			os.Exit(status.ExitStatus())
		}
	}
}
