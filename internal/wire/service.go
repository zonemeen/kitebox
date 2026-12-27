package wire

import "strconv"

// Version identifies the controller and Runner build, independent of HTTP /v1.
const Version = "1.0.1"

// Launch is immutable for one instance. Only the verification key enters the sandbox.
type Launch struct {
	Services       []Service
	ExpiresAt      int64
	VerifyKey      []byte
	ExecutionLimit int
}

const DefaultExecutionLimit = 128
const MaxExecutionLimit = 4096

func LeaseMessage(id string, expires int64) []byte {
	return []byte(id + "." + strconv.FormatInt(expires, 10))
}

// Service is passed to the Runner at launch. Only the operator defines argv.
type Service struct {
	Name           string   `json:"name"`
	Argv           []string `json:"argv"`
	Port           int      `json:"port"`
	HTTPPath       string   `json:"http_path,omitempty"`
	StartupSeconds int      `json:"startup_seconds,omitempty"`
	RestartLimit   int      `json:"restart_limit,omitempty"`
}

func ServicePort(n int) bool { return n >= 1024 && n <= 65535 && n != 8443 }
