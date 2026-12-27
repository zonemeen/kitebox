package runner

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/zonemeen/kitebox/internal/wire"
)

func fileError(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return status.Error(codes.NotFound, "file not found")
	}
	return status.Error(codes.InvalidArgument, "invalid path or file operation")
}

func (s *Server) open(name string, dir bool) (*os.File, error) {
	if !fs.ValidPath(name) {
		return nil, fileError(nil)
	}
	// Do not let a FIFO block the file service before its type can be checked.
	f, err := s.root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, fileError(err)
	}
	info, err := f.Stat()
	if err != nil || (dir && !info.IsDir()) || (!dir && !info.Mode().IsRegular()) {
		f.Close()
		return nil, fileError(err)
	}
	return f, nil
}

func (s *Server) Read(r *wire.Key, stream grpc.ServerStreamingServer[wire.Chunk]) error {
	f, err := s.open(r.Id, false)
	if err != nil {
		return err
	}
	defer f.Close()
	buf := make([]byte, 64<<10)
	for {
		n, err := f.Read(buf)
		if n > 0 {
			if e := stream.Send(&wire.Chunk{Data: buf[:n]}); e != nil {
				return e
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fileError(err)
		}
	}
}

func (s *Server) Write(stream grpc.ClientStreamingServer[wire.Chunk, wire.Empty]) error {
	start, err := stream.Recv()
	if err != nil {
		return err
	}
	name := start.Path
	if !fs.ValidPath(name) || name == "." || len(start.Data) > 0 {
		return fileError(nil)
	}
	dir := path.Dir(name)
	if err = s.root.MkdirAll(dir, 0700); err != nil {
		return fileError(err)
	}
	parent, err := s.root.OpenRoot(dir)
	if err != nil {
		return fileError(err)
	}
	defer parent.Close()
	tmp := ".kitebox-" + rand.Text()
	f, err := parent.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fileError(err)
	}
	defer parent.Remove(tmp)
	defer f.Close()
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if _, err = f.Write(chunk.Data); err != nil {
			return fileError(err)
		}
	}
	if err = f.Close(); err != nil {
		return fileError(err)
	}
	if err = parent.Rename(tmp, path.Base(name)); err != nil {
		return fileError(err)
	}
	return stream.SendAndClose(&wire.Empty{})
}

func (s *Server) List(_ context.Context, r *wire.Key) (*wire.Listing, error) {
	f, err := s.open(r.Id, true)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	files, err := f.Readdir(1001)
	if err != nil && err != io.EOF {
		return nil, fileError(err)
	}
	if len(files) > 1000 {
		return nil, status.Error(codes.ResourceExhausted, "directory too large")
	}
	out := &wire.Listing{}
	for _, fi := range files {
		out.Entries = append(out.Entries, &wire.Entry{Name: fi.Name(), Size: fi.Size(), Directory: fi.IsDir(), Special: !fi.IsDir() && !fi.Mode().IsRegular()})
	}
	return out, nil
}

func (s *Server) Remove(_ context.Context, r *wire.Key) (*wire.Empty, error) {
	if !fs.ValidPath(r.Id) || r.Id == "." {
		return nil, fileError(nil)
	}
	if err := s.root.Remove(r.Id); err != nil {
		return nil, fileError(err)
	}
	return &wire.Empty{}, nil
}
