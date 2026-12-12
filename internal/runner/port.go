package runner

import (
	"net"
	"strconv"
	"time"

	"github.com/zonemeen/kitebox/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) Port(stream grpc.BidiStreamingServer[wire.Chunk, wire.Chunk]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if first.Port < 1024 || first.Port > 65535 || first.Port == 8443 || first.Path != "" || len(first.Data) != 0 {
		return status.Error(codes.InvalidArgument, "invalid service port")
	}
	d := net.Dialer{Timeout: 5 * time.Second}
	conn, err := d.DialContext(stream.Context(), "tcp", "127.0.0.1:"+strconv.Itoa(int(first.Port)))
	if err != nil {
		return status.Error(codes.Unavailable, "service unavailable")
	}
	return wire.Relay(conn, stream)
}
