// kitebox-runner runs inside the sandbox. It never needs host runtime credentials.
package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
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
	if len(args) < 2 || (args[0] != "local" && args[0] != "tls") {
		return errors.New("expected local|tls and sandbox id")
	}
	if os.Getpid() == 1 {
		return supervise()
	}
	if len(args) == 2 {
		args = append(args, "/work")
	}
	// exec.Command resolves argv[0] against the Runner's PATH before setting Cmd.Env.
	for _, arg := range args[3:] {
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
	var opts []grpc.ServerOption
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
	wire.RegisterRunnerServer(s, runner.New(args[1], root, args[3:]...))
	return s.Serve(l)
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
