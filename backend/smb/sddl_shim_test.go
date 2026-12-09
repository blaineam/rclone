package smb

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// cloudsoda/sddl is LGPL-3.0 and cannot be statically linked into the App Store builds.
// go.mod replaces it with third_party/sddl-shim (our own MIT code), which go-smb2 only needs
// for ACL calls this backend never makes. This fails if the replacement is lost.
func TestSDDLIsTheMITShimNotTheLGPLModule(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go tool not found")
	}
	out, err := exec.Command(goBin, "list", "-deps", "-f", "{{with .Module}}{{.Path}} {{.Dir}}{{end}}", ".").CombinedOutput()
	if err != nil {
		t.Skipf("go list failed (offline module cache?): %v\n%s", err, out)
	}
	found := false
	for _, line := range strings.Split(string(out), "\n") {
		if !strings.HasPrefix(line, "github.com/cloudsoda/sddl ") {
			continue
		}
		found = true
		dir := filepath.ToSlash(strings.TrimPrefix(line, "github.com/cloudsoda/sddl "))
		if !strings.HasSuffix(dir, "third_party/sddl-shim") {
			t.Fatalf("sddl resolves to %q, not the in-tree shim", dir)
		}
	}
	if !found {
		t.Fatal("sddl is not in the dependency graph of the SMB backend (go-smb2 changed?)")
	}
}
