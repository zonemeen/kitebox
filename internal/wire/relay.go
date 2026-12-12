package wire

import (
	"io"
	"net"
)

type portStream interface {
	Recv() (*Chunk, error)
	Send(*Chunk) error
}

// Relay owns conn. Closing either side also releases a quiet upgraded connection.
func Relay(conn net.Conn, stream portStream) error {
	defer conn.Close()
	go func() {
		defer conn.Close()
		for {
			chunk, err := stream.Recv()
			if err != nil {
				return
			}
			if _, err = conn.Write(chunk.Data); err != nil {
				return
			}
		}
	}()
	buf := make([]byte, 32<<10)
	for {
		n, err := conn.Read(buf)
		if n > 0 {
			if sendErr := stream.Send(&Chunk{Data: buf[:n]}); sendErr != nil {
				return sendErr
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
