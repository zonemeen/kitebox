package wire

import (
	"fmt"
	"io/fs"
	"regexp"
	"strings"
)

var envKey = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

func (c *Command) Valid() bool {
	if c.Id == "" || len(c.Argv) == 0 || c.Argv[0] == "" || c.Timeout < 1 || c.Timeout > 86400 ||
		(c.Cwd != "" && (!fs.ValidPath(c.Cwd) || strings.ContainsRune(c.Cwd, 0))) || len(c.Stdin) > 32<<10 {
		return false
	}
	for _, arg := range c.Argv {
		if strings.ContainsRune(arg, 0) {
			return false
		}
	}
	for k, v := range c.Env {
		if !envKey.MatchString(k) || strings.ContainsRune(v, 0) {
			return false
		}
	}
	return true
}

func (in *WriteInput) Valid() bool {
	if in.Id == "" || len(in.Data) > 32<<10 {
		return false
	}
	if in.Rows != 0 || in.Cols != 0 {
		return in.Rows > 0 && in.Rows <= 4096 && in.Cols > 0 && in.Cols <= 4096 && !in.Eof && len(in.Data) == 0
	}
	return in.Eof || len(in.Data) > 0
}

// Sign the desired process state separately so a legacy lease signature cannot
// authorize an out-of-order pause or resume.
func StateMessage(id string, version, expires int64, paused bool) []byte {
	return []byte(fmt.Sprintf("process-state/%s/%d/%d/%t", id, version, expires, paused))
}
