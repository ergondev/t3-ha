package snapshot

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ergondev/t3-ha/pkg/k8sclient"
)

type fakeSnapshotClient struct {
	mu     sync.Mutex
	items  map[string]*VolumeSnapshot
	getSeq int
}

func newFakeSnapshotClient() *fakeSnapshotClient {
	return &fakeSnapshotClient{items: make(map[string]*VolumeSnapshot)}
}

func snapKey(ns, name string) string { return ns + "/" + name }

func (f *fakeSnapshotClient) Get(_ context.Context, ns, name string) (*VolumeSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.items[snapKey(ns, name)]
	if !ok {
		return nil, k8sclient.ErrNotFound
	}
	f.getSeq++
	cp := *s
	if f.getSeq >= 2 && s.Status == nil {
		ready := true
		cp.Status = &VolumeSnapshotStatus{ReadyToUse: &ready, RestoreSize: "25Gi"}
		s.Status = cp.Status
	}
	return &cp, nil
}

func (f *fakeSnapshotClient) Create(_ context.Context, snap *VolumeSnapshot) (*VolumeSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *snap
	f.items[snapKey(snap.Metadata.Namespace, snap.Metadata.Name)] = &cp
	out := cp
	return &out, nil
}

func (f *fakeSnapshotClient) List(_ context.Context, ns, _ string) (*VolumeSnapshotList, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var list VolumeSnapshotList
	for _, s := range f.items {
		if s.Metadata.Namespace == ns {
			list.Items = append(list.Items, *s)
		}
	}
	return &list, nil
}

func (f *fakeSnapshotClient) Delete(_ context.Context, ns, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.items, snapKey(ns, name))
	return nil
}

func boolPtr(b bool) *bool { return &b }

func TestManagerCreateWaitReadyAndPrune(t *testing.T) {
	fake := newFakeSnapshotClient()
	mgr, err := NewManager(fake)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	mgr.now = func() time.Time {
		now = now.Add(time.Minute)
		return now
	}

	s1, err := mgr.CreatePreUpgrade(context.Background(), CreateOptions{
		Namespace:               "t3",
		PVCName:                 "data-t3-0",
		VolumeSnapshotClassName: "csi-standard",
	})
	if err != nil {
		t.Fatalf("CreatePreUpgrade s1: %v", err)
	}
	if s1.Spec.VolumeSnapshotClassName == nil || *s1.Spec.VolumeSnapshotClassName != "csi-standard" {
		t.Fatalf("volumeSnapshotClassName = %v, want csi-standard", s1.Spec.VolumeSnapshotClassName)
	}
	if s1.Spec.Source.PersistentVolumeClaimName == nil || *s1.Spec.Source.PersistentVolumeClaimName != "data-t3-0" {
		t.Fatalf("source PVC = %v, want data-t3-0", s1.Spec.Source.PersistentVolumeClaimName)
	}

	readySnap, err := mgr.WaitReady(context.Background(), "t3", s1.Metadata.Name, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	if readySnap.Status == nil || readySnap.Status.ReadyToUse == nil || !*readySnap.Status.ReadyToUse {
		t.Fatalf("expected snapshot readyToUse=true, got %+v", readySnap.Status)
	}

	// Create 2 more ready snapshots and prune keeping 2 newest.
	s2, _ := mgr.CreatePreUpgrade(context.Background(), CreateOptions{Namespace: "t3", PVCName: "data-t3-0"})
	s3, _ := mgr.CreatePreUpgrade(context.Background(), CreateOptions{Namespace: "t3", PVCName: "data-t3-0"})
	fake.items[snapKey("t3", s2.Metadata.Name)].Status = &VolumeSnapshotStatus{ReadyToUse: boolPtr(true)}
	fake.items[snapKey("t3", s3.Metadata.Name)].Status = &VolumeSnapshotStatus{ReadyToUse: boolPtr(true)}

	deleted, err := mgr.PruneOld(context.Background(), "t3", "data-t3-0", 2, s3.Metadata.Name)
	if err != nil {
		t.Fatalf("PruneOld: %v", err)
	}
	if len(deleted) != 1 || deleted[0] != s1.Metadata.Name {
		t.Fatalf("deleted = %v, want [%s]", deleted, s1.Metadata.Name)
	}
}

func TestLongPVCNamesDoNotTruncateTimestampOrCollide(t *testing.T) {
	pvc := "data-production-t3-code-workspace-t3-ha-0"
	a := formatPreUpgradeSnapshotName(pvc, "20261231-100000")
	b := formatPreUpgradeSnapshotName(pvc, "20261231-235959")
	c := formatPreUpgradeSnapshotName("data-production-t3-code-workspace-t3-ha-1", "20261231-100000")

	for _, name := range []string{a, b, c} {
		if len(name) > 63 {
			t.Errorf("snapshot name %q exceeds 63 chars (%d)", name, len(name))
		}
	}
	if a == b {
		t.Fatalf("same-day snapshots for long PVC collided: %q == %q", a, b)
	}
	if a == c {
		t.Fatalf("distinct long PVCs with shared prefix collided: %q == %q", a, c)
	}
	if !strings.HasSuffix(a, "-20261231-100000") || !strings.HasSuffix(b, "-20261231-235959") {
		t.Fatalf("timestamps were truncated: a=%q b=%q", a, b)
	}
}

func TestPruneOldOnlyReadyToUseAndProtectsNewSnapshot(t *testing.T) {
	fake := newFakeSnapshotClient()
	mgr, _ := NewManager(fake)

	if _, err := mgr.PruneOld(context.Background(), "t3", "pvc-0", 0); err == nil {
		t.Fatal("expected error for keep < 1")
	}

	fake.items["t3/snap-old-ready"] = &VolumeSnapshot{
		Metadata: ObjectMeta{Name: "snap-old-ready", Namespace: "t3", CreationTimestamp: "2026-12-31T08:00:00Z"},
		Status:   &VolumeSnapshotStatus{ReadyToUse: boolPtr(true)},
	}
	fake.items["t3/snap-new-ready"] = &VolumeSnapshot{
		Metadata: ObjectMeta{Name: "snap-new-ready", Namespace: "t3", CreationTimestamp: "2026-12-31T09:00:00Z"},
		Status:   &VolumeSnapshotStatus{ReadyToUse: boolPtr(true)},
	}
	fake.items["t3/snap-unready-newest"] = &VolumeSnapshot{
		Metadata: ObjectMeta{Name: "snap-unready-newest", Namespace: "t3", CreationTimestamp: "2026-12-31T10:00:00Z"},
		Status:   &VolumeSnapshotStatus{ReadyToUse: boolPtr(false)},
	}

	// Keep 2: only 2 readyToUse snapshots exist, so unready snapshot must NOT evict snap-old-ready.
	deleted, err := mgr.PruneOld(context.Background(), "t3", "pvc-0", 2)
	if err != nil {
		t.Fatalf("PruneOld(keep=2): %v", err)
	}
	if len(deleted) != 0 {
		t.Fatalf("expected 0 deleted when only 2 ready snapshots exist, got %v", deleted)
	}

	// Keep 1 while protecting snap-old-ready: protected snapshot must never be deleted.
	deleted, err = mgr.PruneOld(context.Background(), "t3", "pvc-0", 1, "snap-old-ready")
	if err != nil {
		t.Fatalf("PruneOld(keep=1, protect): %v", err)
	}
	if len(deleted) != 0 {
		t.Fatalf("expected protected snapshot not deleted, got %v", deleted)
	}
}

func TestWaitReadyReturnsSnapshotError(t *testing.T) {
	fake := newFakeSnapshotClient()
	fake.items["t3/bad"] = &VolumeSnapshot{
		Metadata: ObjectMeta{Name: "bad", Namespace: "t3"},
		Status: &VolumeSnapshotStatus{
			Error: &VolumeSnapshotError{Message: "backend snapshot failed"},
		},
	}
	mgr, _ := NewManager(fake)
	_, err := mgr.WaitReady(context.Background(), "t3", "bad", 5*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "backend snapshot failed") {
		t.Fatalf("expected snapshot error, got %v", err)
	}
}

func TestRenderRollbackPVCManifestRestoreSizeAndSafeSerialization(t *testing.T) {
	snap := &VolumeSnapshot{
		Metadata: ObjectMeta{Name: "snap-1", Namespace: "t3"},
		Status:   &VolumeSnapshotStatus{ReadyToUse: boolPtr(true), RestoreSize: "42Gi"},
	}
	opts := RollbackPVCOptionsFromSnapshot(snap, "data-t3-0-restored", "standard", "ReadWriteMany")
	manifest, err := RenderRollbackPVCManifest(opts)
	if err != nil {
		t.Fatalf("RenderRollbackPVCManifest: %v", err)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(manifest), &parsed); err != nil {
		t.Fatalf("manifest is not valid JSON/YAML: %v\n%s", err, manifest)
	}
	if parsed["apiVersion"] != "v1" || parsed["kind"] != "PersistentVolumeClaim" {
		t.Fatalf("unexpected gvk: %v / %v", parsed["apiVersion"], parsed["kind"])
	}
	spec := parsed["spec"].(map[string]any)
	reqs := spec["resources"].(map[string]any)["requests"].(map[string]any)
	if reqs["storage"] != "42Gi" {
		t.Fatalf("storage = %v, want 42Gi (from status.restoreSize)", reqs["storage"])
	}
	ds := spec["dataSource"].(map[string]any)
	if ds["apiGroup"] != "snapshot.storage.k8s.io" || ds["kind"] != "VolumeSnapshot" || ds["name"] != "snap-1" {
		t.Fatalf("unexpected dataSource: %+v", ds)
	}

	// Verify injection attempt in StorageClassName stays safely quoted as a single JSON string.
	injManifest, err := RenderRollbackPVCManifest(RollbackPVCOptions{
		Namespace:        "t3",
		TargetPVCName:    "pvc-restored",
		SnapshotName:     "snap-1",
		StorageClassName: "std\n  injectedKey: evil",
	})
	if err != nil {
		t.Fatalf("injection manifest: %v", err)
	}
	var injParsed map[string]any
	if err := json.Unmarshal([]byte(injManifest), &injParsed); err != nil {
		t.Fatalf("injection manifest failed JSON parse: %v", err)
	}
	injSpec := injParsed["spec"].(map[string]any)
	if _, exists := injSpec["injectedKey"]; exists {
		t.Fatal("YAML/JSON injection succeeded: injectedKey appeared in spec")
	}

	// Verify default AccessMode is ReadWriteMany (matching chart default).
	modes := injSpec["accessModes"].([]any)
	if len(modes) != 1 || modes[0] != "ReadWriteMany" {
		t.Fatalf("default accessModes = %v, want [ReadWriteMany]", modes)
	}
}

func TestLongPVCLabelValueIsHashTruncatedAndValid(t *testing.T) {
	longPVC := "data-very-long-production-tenant-workspace-statefulset-pvc-name-exceeding-63-chars-0"
	if len(longPVC) <= 63 {
		t.Fatalf("test fixture must exceed 63 chars, got %d", len(longPVC))
	}

	fake := newFakeSnapshotClient()
	mgr, err := NewManager(fake)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	snap, err := mgr.CreatePreUpgrade(context.Background(), CreateOptions{
		Namespace: "t3",
		PVCName:   longPVC,
	})
	if err != nil {
		t.Fatalf("CreatePreUpgrade: %v", err)
	}

	lbl := snap.Metadata.Labels[LabelPVC]
	if len(lbl) > 63 {
		t.Fatalf("label value %q exceeds 63 chars (%d)", lbl, len(lbl))
	}
	if !isValidK8sLabelValue(lbl) {
		t.Fatalf("label value %q is not a valid K8s label value", lbl)
	}

	// Distinct long PVCs with shared 60-char prefix must produce distinct label values.
	otherPVC := "data-very-long-production-tenant-workspace-statefulset-pvc-name-exceeding-63-chars-1"
	if formatLabelValue(longPVC) == formatLabelValue(otherPVC) {
		t.Fatalf("distinct long PVC labels collided: %q", lbl)
	}
}

func TestK8sSnapshotClientWireProtocol(t *testing.T) {
	var seenMethod, seenPath, seenQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenMethod = r.Method
		seenPath = r.URL.Path
		seenQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodPost:
			var in VolumeSnapshot
			_ = json.NewDecoder(r.Body).Decode(&in)
			_ = json.NewEncoder(w).Encode(in)
		case http.MethodGet:
			if strings.Contains(r.URL.RawQuery, "labelSelector") {
				_ = json.NewEncoder(w).Encode(VolumeSnapshotList{APIVersion: VolumeSnapshotAPIVersion, Kind: "VolumeSnapshotList"})
				return
			}
			_ = json.NewEncoder(w).Encode(VolumeSnapshot{APIVersion: VolumeSnapshotAPIVersion, Kind: VolumeSnapshotKind, Metadata: ObjectMeta{Name: "s1", Namespace: "t3"}})
		case http.MethodDelete:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	hc, err := k8sclient.New(k8sclient.Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("k8sclient.New: %v", err)
	}
	sc := NewK8sSnapshotClient(hc)

	if _, err := sc.List(context.Background(), "t3", "app=t3"); err != nil {
		t.Fatalf("List: %v", err)
	}
	if seenMethod != http.MethodGet || seenPath != "/apis/snapshot.storage.k8s.io/v1/namespaces/t3/volumesnapshots" || !strings.Contains(seenQuery, "labelSelector=") {
		t.Errorf("List = %s %s?%s", seenMethod, seenPath, seenQuery)
	}

	if _, err := sc.Get(context.Background(), "t3", "s1"); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if seenPath != "/apis/snapshot.storage.k8s.io/v1/namespaces/t3/volumesnapshots/s1" {
		t.Errorf("Get path = %s", seenPath)
	}

	if err := sc.Delete(context.Background(), "t3", "s1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if seenMethod != http.MethodDelete {
		t.Errorf("Delete method = %s", seenMethod)
	}
}
