package docker

import (
	"bufio"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func TestEngineStream(t *testing.T) {
	// Headers can straddle reads and the final payload can end abruptly.
	raw := "\x01\x00\x00\x00\x00\x00\x00\x03abc\x01\x00\x00\x00\x00\x00\x00\x02de"
	stream := func(data string) *engineStream {
		return &engineStream{reader: bufio.NewReader(iotest.OneByteReader(strings.NewReader(data)))}
	}
	if data, err := io.ReadAll(stream(raw)); err != nil || string(data) != "abcde" {
		t.Fatalf("stdout %q, %v", data, err)
	}
	if _, err := io.ReadAll(stream(raw[:len(raw)-1])); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("accepted partial stdout: %v", err)
	}
	if _, err := io.ReadAll(stream("\x02" + raw[1:])); err == nil {
		t.Fatal("forwarded diagnostics as Runner traffic")
	}
}
