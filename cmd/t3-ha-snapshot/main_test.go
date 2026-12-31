package main

import (
	"encoding/json"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestRollbackManifestFailsClosedWithoutRestoreSizeAndSupportsAccessMode(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "t3-ha-snapshot")
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build t3-ha-snapshot: %v\n%s", err, string(out))
	}

	// Outside a cluster with no --restore-size / --size, rollback-manifest MUST fail closed (non-zero exit).
	cmd := exec.Command(bin, "rollback-manifest",
		"--namespace=t3",
		"--target-pvc=data-restored",
		"--snapshot-name=snap-1",
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected non-zero exit when restoreSize lookup fails without --restore-size, got stdout:\n%s", string(out))
	}

	// With --restore-size explicitly provided, rendering succeeds and defaults accessMode to ReadWriteMany.
	cmdOK := exec.Command(bin, "rollback-manifest",
		"--namespace=t3",
		"--target-pvc=data-restored",
		"--snapshot-name=snap-1",
		"--restore-size=40Gi",
	)
	outOK, err := cmdOK.CombinedOutput()
	if err != nil {
		t.Fatalf("rollback-manifest with --restore-size failed: %v\n%s", err, string(outOK))
	}
	var parsed map[string]any
	if err := json.Unmarshal(outOK, &parsed); err != nil {
		t.Fatalf("invalid JSON manifest: %v\n%s", err, string(outOK))
	}
	spec := parsed["spec"].(map[string]any)
	modes := spec["accessModes"].([]any)
	if len(modes) != 1 || modes[0] != "ReadWriteMany" {
		t.Fatalf("accessModes = %v, want [ReadWriteMany]", modes)
	}
	reqs := spec["resources"].(map[string]any)["requests"].(map[string]any)
	if reqs["storage"] != "40Gi" {
		t.Fatalf("storage = %v, want 40Gi", reqs["storage"])
	}

	// With explicit --access-mode=ReadWriteOnce, rendered manifest honors it.
	cmdRWO := exec.Command(bin, "rollback-manifest",
		"--namespace=t3",
		"--target-pvc=data-restored",
		"--snapshot-name=snap-1",
		"--restore-size=40Gi",
		"--access-mode=ReadWriteOnce",
	)
	outRWO, err := cmdRWO.CombinedOutput()
	if err != nil {
		t.Fatalf("rollback-manifest with --access-mode failed: %v\n%s", err, string(outRWO))
	}
	if !strings.Contains(string(outRWO), `"ReadWriteOnce"`) {
		t.Fatalf("expected ReadWriteOnce in manifest:\n%s", string(outRWO))
	}
}
