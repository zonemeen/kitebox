package docker

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// New resolves the selected Docker endpoint once. Only the long-lived exec
// stream uses the local socket. Remote contexts and custom API versions keep
// the CLI's transport, credentials and version negotiation.
func New(runner, dockerContext string, hosted bool) Runtime {
	d := Runtime{Runner: runner, Context: dockerContext, Hosted: hosted}
	if os.Getenv("DOCKER_API_VERSION") != "" {
		return d
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	out, err := d.do(ctx, "context", "inspect", "--format", `{{.Name}} {{(index .Endpoints "docker").Host}}`)
	name, endpoint, _ := strings.Cut(out, " ")
	if path, ok := strings.CutPrefix(endpoint, "unix://"); err == nil && ok && filepath.IsAbs(path) {
		// Keep lifecycle commands on the same engine if the operator later
		// changes the default CLI context. Preserve an explicit DOCKER_HOST.
		if dockerContext == "" && os.Getenv("DOCKER_HOST") == "" {
			d.Context = name
		}
		d.socket = path
	}
	return d
}

var engineID = regexp.MustCompile("^[0-9a-f]{64}$")

// Open a non-TTY exec session. The only command sent to the Engine is the
// same fixed Runner relay used by "docker exec -i". No host socket is mounted.
func execStream(ctx context.Context, socket, uid string) (net.Conn, error) {
	if !engineID.MatchString(uid) {
		return nil, errors.New("invalid Docker container ID")
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		return nil, err
	}
	stream := &engineStream{Conn: conn, reader: bufio.NewReader(conn)}
	deadline := time.Now().Add(5 * time.Second)
	if t, ok := ctx.Deadline(); ok && t.Before(deadline) {
		deadline = t
	}
	if err = conn.SetDeadline(deadline); err == nil {
		err = stream.start(uid)
	}
	if err == nil {
		err = conn.SetDeadline(time.Time{})
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	return stream, nil
}

type engineStream struct {
	net.Conn
	reader *bufio.Reader
	left   uint32
}

func (s *engineStream) start(uid string) error {
	post := func(path, body string, upgrade bool) (*http.Response, error) {
		req, err := http.NewRequest("POST", "http://docker/v1.44"+path, strings.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		if upgrade {
			req.Header.Set("Connection", "Upgrade")
			req.Header.Set("Upgrade", "tcp")
		}
		if err := req.Write(s.Conn); err != nil {
			return nil, err
		}
		return http.ReadResponse(s.reader, req)
	}
	res, err := post("/containers/"+uid+"/exec",
		`{"AttachStdin":true,"AttachStdout":true,"Cmd":["`+executable+`","connect"]}`, false)
	if err != nil {
		return err
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, 4096))
	res.Body.Close()
	var created struct{ ID string }
	if err != nil || res.StatusCode != 201 || json.Unmarshal(data, &created) != nil || !engineID.MatchString(created.ID) {
		return errors.New("Docker exec creation failed")
	}
	res, err = post("/exec/"+created.ID+"/start", `{"Detach":false,"Tty":false}`, true)
	if err != nil {
		return err
	}
	if res.StatusCode != http.StatusSwitchingProtocols {
		return errors.New("Docker exec upgrade failed")
	}
	return nil
}

// Docker frames stdout with an eight-byte header. Consume it in place,
// including any bytes buffered while reading the HTTP upgrade response.
func (s *engineStream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for s.left == 0 {
		var header [8]byte
		if _, err := io.ReadFull(s.reader, header[:]); err != nil {
			return 0, err
		}
		if header[0] != 1 {
			return 0, errors.New("unexpected Docker output stream")
		}
		s.left = binary.BigEndian.Uint32(header[4:])
	}
	n, err := s.reader.Read(p[:min(uint64(len(p)), uint64(s.left))])
	s.left -= uint32(n)
	if err == io.EOF && s.left != 0 {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}
