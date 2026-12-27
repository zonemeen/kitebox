package kitebox

import (
	"encoding/json"
	"testing"
)

func TestProfile(t *testing.T) {
	tenant := testTenant()
	p := tenant.Profiles["dev"].WithDefaults()
	if p.Network != "none" || len(p.Ports) != 0 || p.WorkDir != "/work" || p.UID != 65532 ||
		p.GID != 65532 || p.TmpMiB != 32 || p.SeccompProfile != "" {
		t.Fatal("unexpected defaults", p)
	}
	for _, invalid := range []string{
		`{"https_proxy":"http://proxy:3128"}`,
		`{"network":"private","https_proxy":"http://token@proxy:3128"}`,
		`{"network":"private","https_proxy":"http://proxy:3128","env":{"HTTPS_PROXY":"override"}}`,
		`{"execution_limit":-1}`, `{"execution_limit":4097}`,
		`{"services":[{"name":"web","port":4500}]}`,
		`{"services":[{"name":"web","port":8443,"argv":["start"]}]}`,
		`{"services":[{"name":"web","port":4500,"argv":["start"],"restart_limit":-1}]}`,
		`{"services":[{"name":"web","port":4500,"argv":["start"],"http_path":"https://example.com"}]}`,
		`{"services":[{"name":"web","port":4500,"argv":["start"]},{"name":"api","port":4500,"argv":["start"]}]}`,
		`{"network":"host"}`, `{"network":"container:other"}`, `{"ports":[80]}`,
		`{"ports":[8443]}`, `{"ports":[65536]}`, `{"ports":[4500,4500]}`,
		`{"uid":-1}`, `{"gid":-1}`, `{"tmp_mib":-1}`, `{"work_dir":"/identity"}`,
		`{"work_dir":"/a/../b"}`, `{"env":{"a=b":"c"}}`, `{"seccomp_profile":"../other.json"}`,
		`{"mounts":[{"path":"/tools","volume":"/etc"}]}`,
		`{"mounts":[{"path":"/work/sub","size_mib":4}]}`,
		`{"mounts":[{"path":"/tools","volume":"kb-other"}]}`,
		`{"mounts":[{"path":"/tools","volume":"data","size_mib":4}]}`,
	} {
		q := p
		if err := json.Unmarshal([]byte(invalid), &q); err != nil {
			t.Fatal(err)
		}
		tenant.Profiles["dev"] = q
		if tenant.Validate() == nil {
			t.Error("accepted", invalid)
		}
	}
}
