package t3ha_test

import (
	"os/exec"
	"strings"
	"testing"
)

func TestHelmTemplateHAAndLeastPrivilegeRBAC(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm not installed in PATH")
	}

	// Default render: 2 replicas, Parallel, shared PVC, isolated ws-relay admin, least-privilege RBAC.
	outBytes, err := exec.Command("helm", "template", "t3-ha", "deploy/charts/t3-ha").CombinedOutput()
	if err != nil {
		t.Fatalf("helm template defaults failed: %v\n%s", err, string(outBytes))
	}
	out := string(outBytes)

	for _, want := range []string{
		"podManagementPolicy: Parallel",
		"replicas: 2",
		"kind: PersistentVolumeClaim",
		"ReadWriteMany",
		"name: t3-ha-writer",
		"name: t3-ha-ws-relay",
		"automountServiceAccountToken: false",
		"resourceNames:",
		"--admin-addr=127.0.0.1:8082",
		"--probe-addr=:8081",
		"--blue-url=http://t3-ha-0.t3-ha:3773",
		"--green-url=http://t3-ha-1.t3-ha:3773",
		"--blue-probe-url=http://t3-ha-0.t3-ha:8081",
		"--green-probe-url=http://t3-ha-1.t3-ha:8081",
		"--auto-failover=true",
		"--leader-probe-path=/leaderz",
		"--failover-retry-timeout=15s",
		"runAsNonRoot: true",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("default helm template missing %q", want)
		}
	}

	// Default render must NOT include snapshot RBAC, lease delete verb, or admin port on ws-relay Service.
	for _, forbid := range []string{
		"volumesnapshots",
		"- delete",
		"targetPort: admin",
	} {
		if strings.Contains(out, forbid) {
			t.Errorf("default helm template unexpectedly contains %q", forbid)
		}
	}

	// Snapshot-enabled render must create separate snapshot ServiceAccount and Role.
	snapOutBytes, err := exec.Command("helm", "template", "t3-ha", "deploy/charts/t3-ha",
		"--set", "snapshot.enabled=true",
		"--set", "snapshot.volumeSnapshotClassName=csi-standard",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template snapshot failed: %v\n%s", err, string(snapOutBytes))
	}
	snapOut := string(snapOutBytes)
	for _, want := range []string{
		"name: t3-ha-snapshot",
		"volumesnapshots",
		"serviceAccountName: t3-ha-snapshot",
		"helm.sh/hook: pre-upgrade",
		`helm.sh/hook-weight: "-10"`,
		"helm.sh/hook-delete-policy: before-hook-creation",
	} {
		if !strings.Contains(snapOut, want) {
			t.Errorf("snapshot helm template missing %q", want)
		}
	}
	if count := strings.Count(snapOut, `helm.sh/hook-weight: "-10"`); count != 3 {
		t.Errorf("expected 3 pre-upgrade weight -10 resources (ServiceAccount, Role, RoleBinding), got %d", count)
	}

	// persistence.mode=perReplica with replicas > 1 MUST fail closed.
	perReplicaFail, err := exec.Command("helm", "template", "t3-ha", "deploy/charts/t3-ha",
		"--set", "persistence.mode=perReplica",
		"--set", "statefulset.replicas=2",
	).CombinedOutput()
	if err == nil {
		t.Fatalf("expected helm template to fail for perReplica with replicas=2:\n%s", string(perReplicaFail))
	}

	// persistence.mode=perReplica with replicas=1 must succeed.
	perReplicaOK, err := exec.Command("helm", "template", "t3-ha", "deploy/charts/t3-ha",
		"--set", "persistence.mode=perReplica",
		"--set", "statefulset.replicas=1",
		"--set", "persistence.accessModes[0]=ReadWriteOnce",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("expected helm template to succeed for perReplica with replicas=1: %v\n%s", err, string(perReplicaOK))
	}

	// Disabling serviceAccount.writer.create without an explicit name MUST fail (never bind to default).
	failOut, err := exec.Command("helm", "template", "t3-ha", "deploy/charts/t3-ha",
		"--set", "serviceAccount.writer.create=false",
	).CombinedOutput()
	if err == nil {
		t.Fatalf("expected helm template to fail when serviceAccount.writer.create=false and name is empty:\n%s", string(failOut))
	}
}
