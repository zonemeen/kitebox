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

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"kitebox/internal/runner"
	"kitebox/internal/wire"
)

const socket = "/tmp/kitebox.sock"

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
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
	if len(args) != 2 || (args[0] != "local" && args[0] != "tls") {
		return errors.New("expected local|tls and sandbox id")
	}
	root, err := os.OpenRoot("/work")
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
	wire.RegisterRunnerServer(s, runner.New(args[1], root))
	return s.Serve(l)
}
