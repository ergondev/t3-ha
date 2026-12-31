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
		cp.Status = &VolumeSnapshotStatus{ReadyToUse: &ready, RestoreSize: "10Gi"}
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

	// Create 2 more snapshots and prune keeping 2 newest.
	_, _ = mgr.CreatePreUpgrade(context.Background(), CreateOptions{Namespace: "t3", PVCName: "data-t3-0"})
	_, _ = mgr.CreatePreUpgrade(context.Background(), CreateOptions{Namespace: "t3", PVCName: "data-t3-0"})
	deleted, err := mgr.PruneOld(context.Background(), "t3", "data-t3-0", 2)
	if err != nil {
		t.Fatalf("PruneOld: %v", err)
	}
	if len(deleted) != 1 || deleted[0] != s1.Metadata.Name {
		t.Fatalf("deleted = %v, want [%s]", deleted, s1.Metadata.Name)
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

func TestRenderRollbackPVCManifest(t *testing.T) {
	yaml, err := RenderRollbackPVCManifest(RollbackPVCOptions{
		Namespace:        "t3",
		TargetPVCName:    "data-t3-0-restored",
		SnapshotName:     "data-t3-0-pre-upgrade-20261231-100100",
		StorageClassName: "standard",
		Size:             "20Gi",
	})
	if err != nil {
		t.Fatalf("RenderRollbackPVCManifest: %v", err)
	}
	for _, want := range []string{
		"apiVersion: v1",
		"kind: PersistentVolumeClaim",
		"name: data-t3-0-restored",
		"storageClassName: standard",
		"apiGroup: snapshot.storage.k8s.io",
		"kind: VolumeSnapshot",
		"name: data-t3-0-pre-upgrade-20261231-100100",
		"storage: 20Gi",
	} {
		if !strings.Contains(yaml, want) {
			t.Errorf("manifest missing %q:\n%s", want, yaml)
		}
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
