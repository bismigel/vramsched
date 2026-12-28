package driver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type mockPodState struct {
	manifest  map[string]any
	phase     string
	podIP     string
	waiting   string
	gets      int
	runningAt int // number of GETs before Running; 0 = never unless set
}

type mockK8sAPI struct {
	mu        sync.Mutex
	pods      map[string]*mockPodState
	manifests []map[string]any
	onGet     func(p *mockPodState)
}

func newMockK8sAPI() *mockK8sAPI {
	return &mockK8sAPI{pods: make(map[string]*mockPodState)}
}

func (m *mockK8sAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const prefix = "/api/v1/namespaces/default/pods"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		http.NotFound(w, r)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, prefix)
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case rest == "" && r.Method == http.MethodPost:
		var manifest map[string]any
		if err := json.NewDecoder(r.Body).Decode(&manifest); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		md, _ := manifest["metadata"].(map[string]any)
		name, _ := md["name"].(string)
		if _, exists := m.pods[name]; exists {
			http.Error(w, "already exists", http.StatusConflict)
			return
		}
		p := &mockPodState{manifest: manifest, phase: "Pending"}
		m.pods[name] = p
		m.manifests = append(m.manifests, manifest)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"name": name}})
	case rest == "":
		http.NotFound(w, r)
	case strings.HasPrefix(rest, "/"):
		name := strings.TrimPrefix(rest, "/")
		p, exists := m.pods[name]
		switch r.Method {
		case http.MethodGet:
			if !exists {
				http.NotFound(w, r)
				return
			}
			p.gets++
			if m.onGet != nil {
				m.onGet(p)
			}
			status := map[string]any{
				"phase": p.phase,
				"podIP": p.podIP,
			}
			if p.waiting != "" {
				status["containerStatuses"] = []map[string]any{{
					"state": map[string]any{
						"waiting": map[string]any{"reason": p.waiting},
					},
				}}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": name, "namespace": "default"},
				"status":   status,
			})
		case http.MethodDelete:
			if !exists {
				http.NotFound(w, r)
				return
			}
			delete(m.pods, name)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "Success"})
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}
}

func (m *mockK8sAPI) podNames() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.pods))
	for name := range m.pods {
		out = append(out, name)
	}
	return out
}

func TestK8sPodDriverAcquireAndRelease(t *testing.T) {
	healthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer healthSrv.Close()

	api := newMockK8sAPI()
	api.onGet = func(p *mockPodState) {
		if p.gets >= 2 && p.phase == "Pending" {
			p.phase = "Running"
			p.podIP = "10.0.0.5"
		}
	}
	k8sSrv := httptest.NewServer(api)
	defer k8sSrv.Close()

	d, err := NewK8sPodDriver(K8sPodOptions{
		ID:              "m1",
		Namespace:       "default",
		PodName:         "vramsched-m1",
		Image:           "llama-server:latest",
		RuntimeClass:    "nvidia",
		NodeName:        "malunggay-ai",
		ContainerPort:   8000,
		GPUEnvVar:       "NVIDIA_VISIBLE_DEVICES",
		GPUEnvValue:     "1",
		Env:             map[string]string{"FOO": "bar"},
		VolumeMounts:    []K8sVolumeMount{{Name: "models", PVCName: "models", MountPath: "/models", ReadOnly: true}},
		StartupTimeout:  2 * time.Second,
		ShutdownTimeout: time.Second,
		HealthPath:      "/health",
		HealthInterval:  10 * time.Millisecond,
		APIServerURL:    k8sSrv.URL,
		APIClient:       k8sSrv.Client(),
		HealthClient:    healthSrv.Client(),
		EndpointBuilder: func(podIP string, port int) string {
			if podIP != "10.0.0.5" || port != 8000 {
				t.Errorf("EndpointBuilder got podIP=%q port=%d", podIP, port)
			}
			return healthSrv.URL
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	ep, err := d.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if ep != healthSrv.URL {
		t.Fatalf("endpoint = %q, want %q", ep, healthSrv.URL)
	}
	state, _ := d.State(ctx)
	if state != StateActive {
		t.Fatalf("state = %s, want Active", state)
	}

	// Verify manifest contents.
	api.mu.Lock()
	if len(api.manifests) != 1 {
		t.Fatalf("manifests = %d, want 1", len(api.manifests))
	}
	spec := api.manifests[0]["spec"].(map[string]any)
	if spec["runtimeClassName"] != "nvidia" {
		t.Errorf("runtimeClassName = %v", spec["runtimeClassName"])
	}
	if spec["nodeName"] != "malunggay-ai" {
		t.Errorf("nodeName = %v", spec["nodeName"])
	}
	if spec["restartPolicy"] != "Never" {
		t.Errorf("restartPolicy = %v", spec["restartPolicy"])
	}
	containers := spec["containers"].([]any)
	container := containers[0].(map[string]any)
	envList := container["env"].([]any)
	foundGPU := false
	for _, raw := range envList {
		e := raw.(map[string]any)
		if e["name"] == "NVIDIA_VISIBLE_DEVICES" && e["value"] == "1" {
			foundGPU = true
		}
		if e["name"] == "FOO" && e["value"] != "bar" {
			t.Errorf("FOO env = %v", e["value"])
		}
	}
	if !foundGPU {
		t.Errorf("manifest missing NVIDIA_VISIBLE_DEVICES=1: %+v", envList)
	}
	vols := spec["volumes"].([]any)
	pvc := vols[0].(map[string]any)["persistentVolumeClaim"].(map[string]any)
	if pvc["claimName"] != "models" {
		t.Errorf("pvc claimName = %v", pvc["claimName"])
	}
	api.mu.Unlock()

	if err := d.Release(ctx, StateSleepingL1); !errors.Is(err, ErrUnsupportedTarget) {
		t.Fatalf("Release(L1) error = %v, want ErrUnsupportedTarget", err)
	}
	if err := d.Release(ctx, StateUnloaded); err != nil {
		t.Fatalf("Release: %v", err)
	}
	state, _ = d.State(ctx)
	if state != StateUnloaded {
		t.Fatalf("state after release = %s", state)
	}
	if names := api.podNames(); len(names) != 0 {
		t.Fatalf("pods remain after release: %v", names)
	}
}

func TestK8sPodDriverFailsFastOnPodFailure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		phase   string
		waiting string
	}{
		{name: "Failed phase", phase: "Failed"},
		{name: "ImagePullBackOff", phase: "Pending", waiting: "ImagePullBackOff"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := newMockK8sAPI()
			api.onGet = func(p *mockPodState) {
				if p.gets >= 1 {
					p.phase = tc.phase
					p.waiting = tc.waiting
				}
			}
			k8sSrv := httptest.NewServer(api)
			defer k8sSrv.Close()

			d, err := NewK8sPodDriver(K8sPodOptions{
				ID:              "fail",
				Image:           "img",
				StartupTimeout:  2 * time.Second,
				ShutdownTimeout: time.Second,
				HealthInterval:  10 * time.Millisecond,
				APIServerURL:    k8sSrv.URL,
				APIClient:       k8sSrv.Client(),
			})
			if err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			_, err = d.Acquire(context.Background())
			if err == nil {
				t.Fatal("expected Acquire failure")
			}
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Fatalf("failure detection took %v; want fail-fast", elapsed)
			}
			state, _ := d.State(context.Background())
			if state != StateUnloaded {
				t.Fatalf("state = %s, want Unloaded", state)
			}
			if names := api.podNames(); len(names) != 0 {
				t.Fatalf("failed pod not deleted: %v", names)
			}
		})
	}
}

func TestK8sPodDriverCancelDuringStartupCleansUp(t *testing.T) {
	api := newMockK8sAPI()
	k8sSrv := httptest.NewServer(api)
	defer k8sSrv.Close()
	d, err := NewK8sPodDriver(K8sPodOptions{
		ID:              "stuck",
		Image:           "img",
		StartupTimeout:  5 * time.Second,
		ShutdownTimeout: time.Second,
		HealthInterval:  10 * time.Millisecond,
		APIServerURL:    k8sSrv.URL,
		APIClient:       k8sSrv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if _, err := d.Acquire(ctx); err == nil {
		t.Fatal("expected Acquire cancellation error")
	}
	state, _ := d.State(context.Background())
	if state != StateUnloaded {
		t.Fatalf("state = %s, want Unloaded", state)
	}
	if names := api.podNames(); len(names) != 0 {
		t.Fatalf("pod not cleaned up after cancellation: %v", names)
	}
}

func TestLoadKubeconfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "kubeconfig")
	content := `apiVersion: v1
kind: Config
current-context: test-ctx
clusters:
  - name: test-cluster
    cluster:
      server: https://127.0.0.1:6443
      certificate-authority-data: Y2VydA==
users:
  - name: test-user
    user:
      token: tok-123
contexts:
  - name: test-ctx
    context:
      cluster: test-cluster
      user: test-user
`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadKubeconfig(path)
	if err != nil {
		t.Fatalf("loadKubeconfig: %v", err)
	}
	if cfg.Server != "https://127.0.0.1:6443" {
		t.Errorf("server = %q", cfg.Server)
	}
	if cfg.Token != "tok-123" {
		t.Errorf("token = %q", cfg.Token)
	}
	if cfg.Client == nil {
		t.Error("expected non-nil HTTP client")
	}
}

func TestK8sPodDriverResourcesAndAdoptRunning(t *testing.T) {
	healthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer healthSrv.Close()

	api := newMockK8sAPI()
	// Pre-populate an already-running pod to verify startup adoption.
	api.pods["vramsched-adopt"] = &mockPodState{phase: "Running", podIP: "10.42.0.99"}
	k8sSrv := httptest.NewServer(api)
	defer k8sSrv.Close()

	d, err := NewK8sPodDriver(K8sPodOptions{
		ID:                "adopt",
		Namespace:         "default",
		PodName:           "vramsched-adopt",
		Image:             "llama-server:latest",
		ImagePullPolicy:   "IfNotPresent",
		ContainerPort:     8000,
		PriorityClassName: "inference-critical",
		VolumeMounts:      []K8sVolumeMount{{Name: "data", EmptyDir: true, MountPath: "/data"}},
		Requests:          map[string]string{"cpu": "2", "memory": "13Gi", "nvidia.com/gpu": "1"},
		Limits:            map[string]string{"memory": "18Gi", "nvidia.com/gpu": "1"},
		AdoptRunning:      true,
		APIServerURL:      k8sSrv.URL,
		APIClient:         k8sSrv.Client(),
		HealthClient:      healthSrv.Client(),
		EndpointBuilder: func(podIP string, port int) string {
			return healthSrv.URL
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Verify manifest emits resources.requests, resources.limits, imagePullPolicy, and emptyDir.
	manifest := d.buildPodManifest()
	spec := manifest["spec"].(map[string]any)
	containers := spec["containers"].([]map[string]any)
	if containers[0]["imagePullPolicy"] != "IfNotPresent" {
		t.Fatalf("imagePullPolicy = %v", containers[0]["imagePullPolicy"])
	}
	if spec["priorityClassName"] != "inference-critical" {
		t.Fatalf("priorityClassName = %v", spec["priorityClassName"])
	}
	vols := spec["volumes"].([]map[string]any)
	if len(vols) != 1 || vols[0]["emptyDir"] == nil {
		t.Fatalf("expected emptyDir volume, got %+v", vols)
	}
	res, ok := containers[0]["resources"].(map[string]any)
	if !ok {
		t.Fatalf("missing resources block in pod manifest: %+v", containers[0])
	}
	reqs := res["requests"].(map[string]string)
	lims := res["limits"].(map[string]string)
	if reqs["nvidia.com/gpu"] != "1" || reqs["memory"] != "13Gi" || lims["memory"] != "18Gi" {
		t.Fatalf("unexpected resources: reqs=%+v lims=%+v", reqs, lims)
	}

	// State() adopts the already-running healthy pod without creating a new one.
	ctx := context.Background()
	st, err := d.State(ctx)
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	if st != StateActive {
		t.Fatalf("State = %s, want Active (adopted)", st)
	}
	if d.Endpoint() != healthSrv.URL {
		t.Fatalf("Endpoint = %q, want %q", d.Endpoint(), healthSrv.URL)
	}
	ep, err := d.Acquire(ctx)
	if err != nil || ep != healthSrv.URL {
		t.Fatalf("Acquire after adopt = (%q, %v)", ep, err)
	}
	if len(api.manifests) != 0 {
		t.Fatalf("expected 0 pod creations when adopting running pod, got %d", len(api.manifests))
	}
}

func TestK8sPodDriverResourceClaims(t *testing.T) {
	d, err := NewK8sPodDriver(K8sPodOptions{
		ID:            "dra-model",
		Namespace:     "default",
		PodName:       "vramsched-dra",
		Image:         "vllm:latest",
		ContainerPort: 8000,
		ResourceClaims: []K8sResourceClaim{
			{Name: "gpu-claim", ResourceClaimName: "my-gpu-claim"},
			{Name: "high-mem", ResourceClaimTemplateName: "high-mem-template"},
		},
		Requests:     map[string]string{"nvidia.com/gpu": "1"},
		Limits:       map[string]string{"memory": "18Gi"},
		APIServerURL: "http://127.0.0.1:1",
	})
	if err != nil {
		t.Fatal(err)
	}

	manifest := d.buildPodManifest()
	spec := manifest["spec"].(map[string]any)
	claims, ok := spec["resourceClaims"].([]map[string]any)
	if !ok {
		t.Fatalf("missing resourceClaims in pod spec: %+v", spec)
	}
	if len(claims) != 2 {
		t.Fatalf("resourceClaims count = %d, want 2", len(claims))
	}

	// First claim: direct ResourceClaim reference
	if claims[0]["name"] != "gpu-claim" || claims[0]["resourceClaimName"] != "my-gpu-claim" {
		t.Fatalf("claim[0] = %+v, want name=gpu-claim resourceClaimName=my-gpu-claim", claims[0])
	}
	if _, hasRequest := claims[0]["request"]; hasRequest {
		t.Fatalf("claim[0] should not have request: %+v", claims[0])
	}
	if _, hasTemplate := claims[0]["resourceClaimTemplateName"]; hasTemplate {
		t.Fatalf("claim[0] should not have resourceClaimTemplateName: %+v", claims[0])
	}

	// Second claim: ResourceClaimTemplate reference
	if claims[1]["name"] != "high-mem" || claims[1]["resourceClaimTemplateName"] != "high-mem-template" {
		t.Fatalf("claim[1] = %+v, want name=high-mem resourceClaimTemplateName=high-mem-template", claims[1])
	}
	if _, hasRequest := claims[1]["resourceClaimName"]; hasRequest {
		t.Fatalf("claim[1] should not have resourceClaimName: %+v", claims[1])
	}

	// Container-level resources.claims must also be present (D29).
	containers := spec["containers"].([]map[string]any)
	res, ok := containers[0]["resources"].(map[string]any)
	if !ok {
		t.Fatalf("missing container resources: %+v", containers[0])
	}
	cclaims, ok := res["claims"].([]map[string]any)
	if !ok || len(cclaims) != 2 {
		t.Fatalf("container resources.claims = %+v, want 2 entries", res["claims"])
	}
	if cclaims[0]["name"] != "gpu-claim" || cclaims[1]["name"] != "high-mem" {
		t.Fatalf("container claims = %+v, want name-only entries in order", cclaims)
	}
	for _, c := range cclaims {
		if _, hasRequest := c["request"]; hasRequest {
			t.Fatalf("container claim must be name-only per T25: %+v", c)
		}
	}
	// Classic requests/limits are preserved alongside claims (T25).
	reqs, ok := res["requests"].(map[string]string)
	if !ok || reqs["nvidia.com/gpu"] != "1" {
		t.Fatalf("requests not preserved alongside claims: %+v", res)
	}
	lims, ok := res["limits"].(map[string]string)
	if !ok || lims["memory"] != "18Gi" {
		t.Fatalf("limits not preserved alongside claims: %+v", res)
	}
}

func TestK8sPodDriverNoResourceClaimsOmitsField(t *testing.T) {
	d, err := NewK8sPodDriver(K8sPodOptions{
		ID:            "no-dra",
		Namespace:     "default",
		PodName:       "vramsched-nodra",
		Image:         "vllm:latest",
		ContainerPort: 8000,
		APIServerURL:  "http://127.0.0.1:1",
	})
	if err != nil {
		t.Fatal(err)
	}
	manifest := d.buildPodManifest()
	spec := manifest["spec"].(map[string]any)
	if _, ok := spec["resourceClaims"]; ok {
		t.Fatalf("resourceClaims should be omitted when empty: %+v", spec["resourceClaims"])
	}
	containers := spec["containers"].([]map[string]any)
	if res, ok := containers[0]["resources"].(map[string]any); ok {
		if _, hasClaims := res["claims"]; hasClaims {
			t.Fatalf("container resources.claims should be omitted when empty: %+v", res)
		}
	}
}

func TestK8sPodDriverResourceClaimsCreatePodBody(t *testing.T) {
	healthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer healthSrv.Close()

	api := newMockK8sAPI()
	api.onGet = func(p *mockPodState) {
		if p.gets >= 2 && p.phase == "Pending" {
			p.phase = "Running"
			p.podIP = "10.0.0.7"
		}
	}
	k8sSrv := httptest.NewServer(api)
	defer k8sSrv.Close()

	d, err := NewK8sPodDriver(K8sPodOptions{
		ID:              "dra-body",
		Namespace:       "default",
		PodName:         "vramsched-dra-body",
		Image:           "vllm:latest",
		ContainerPort:   8000,
		StartupTimeout:  2 * time.Second,
		ShutdownTimeout: time.Second,
		HealthPath:      "/health",
		HealthInterval:  10 * time.Millisecond,
		ResourceClaims: []K8sResourceClaim{
			{Name: "gpu", ResourceClaimName: "my-gpu-claim"},
			{Name: "high-mem", ResourceClaimTemplateName: "high-mem-template"},
		},
		Requests:        map[string]string{"nvidia.com/gpu": "1"},
		APIServerURL:    k8sSrv.URL,
		APIClient:       k8sSrv.Client(),
		HealthClient:    healthSrv.Client(),
		EndpointBuilder: func(podIP string, port int) string { return healthSrv.URL },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := d.Acquire(ctx); err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	// The createPod request body must carry the DRA shape settled in T25.
	api.mu.Lock()
	manifests := append([]map[string]any(nil), api.manifests...)
	api.mu.Unlock()
	if len(manifests) != 1 {
		t.Fatalf("manifests = %d, want 1", len(manifests))
	}
	spec := manifests[0]["spec"].(map[string]any)
	claimsRaw, ok := spec["resourceClaims"].([]any)
	if !ok || len(claimsRaw) != 2 {
		t.Fatalf("pod resourceClaims = %+v, want 2 entries", spec["resourceClaims"])
	}
	c0 := claimsRaw[0].(map[string]any)
	if c0["name"] != "gpu" || c0["resourceClaimName"] != "my-gpu-claim" {
		t.Fatalf("claim[0] = %+v, want name=gpu resourceClaimName=my-gpu-claim", c0)
	}
	if _, hasRequest := c0["request"]; hasRequest {
		t.Fatalf("claim[0] must use resourceClaimName, not request: %+v", c0)
	}
	c1 := claimsRaw[1].(map[string]any)
	if c1["name"] != "high-mem" || c1["resourceClaimTemplateName"] != "high-mem-template" {
		t.Fatalf("claim[1] = %+v", c1)
	}
	containers := spec["containers"].([]any)
	container := containers[0].(map[string]any)
	res, ok := container["resources"].(map[string]any)
	if !ok {
		t.Fatalf("missing container resources: %+v", container)
	}
	cclaims, ok := res["claims"].([]any)
	if !ok || len(cclaims) != 2 {
		t.Fatalf("container resources.claims = %+v, want 2 entries", res["claims"])
	}
	cc0 := cclaims[0].(map[string]any)
	if cc0["name"] != "gpu" {
		t.Fatalf("container claim[0] = %+v", cc0)
	}
	if _, hasRequest := cc0["request"]; hasRequest {
		t.Fatalf("container claim must be name-only: %+v", cc0)
	}
	reqs, ok := res["requests"].(map[string]any)
	if !ok || reqs["nvidia.com/gpu"] != "1" {
		t.Fatalf("classic requests not preserved: %+v", res)
	}

	if err := d.Release(ctx, StateUnloaded); err != nil {
		t.Fatalf("Release: %v", err)
	}
}
