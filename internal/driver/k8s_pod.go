package driver

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

// K8sVolumeMount describes one volume mounted into a spawned Pod.
type K8sVolumeMount struct {
	Name      string
	PVCName   string
	HostPath  string
	EmptyDir  bool
	MountPath string
	ReadOnly  bool
}

// K8sResourceClaim references a Kubernetes DRA ResourceClaim or
// ResourceClaimTemplate to attach to the pod. Exactly one of
// ResourceClaimName or ResourceClaimTemplateName must be set.
type K8sResourceClaim struct {
	Name                      string
	ResourceClaimName         string
	ResourceClaimTemplateName string
}

// K8sPodOptions configures the native Kubernetes Pod engine driver.
type K8sPodOptions struct {
	ID                string
	Namespace         string
	PodName           string
	Image             string
	ImagePullPolicy   string
	Command           []string
	Args              []string
	Env               map[string]string
	ContainerPort     int
	RuntimeClass      string
	NodeName          string
	PriorityClassName string
	ServiceAccount    string
	Kubeconfig        string
	Labels            map[string]string
	VolumeMounts      []K8sVolumeMount
	Requests          map[string]string
	Limits            map[string]string
	ResourceClaims    []K8sResourceClaim
	AdoptRunning      bool
	GPUEnvVar         string
	GPUEnvValue       string
	VRAMRequiredMB    int64
	HostRAMRequiredMB int64
	StartupTimeout    time.Duration
	ShutdownTimeout   time.Duration
	HealthPath        string
	HealthInterval    time.Duration

	// Overrides for tests.
	APIServerURL    string
	APIClient       *http.Client
	HealthClient    *http.Client
	EndpointBuilder func(podIP string, port int) string
}

// K8sPodDriver creates/deletes a single Kubernetes Pod per model and routes
// requests directly to the Pod IP (no kubectl or port-forward).
type K8sPodDriver struct {
	id                string
	namespace         string
	podName           string
	image             string
	imagePullPolicy   string
	command           []string
	args              []string
	env               map[string]string
	containerPort     int
	runtimeClass      string
	nodeName          string
	priorityClassName string
	serviceAccount    string
	labels            map[string]string
	volumeMounts      []K8sVolumeMount
	requests          map[string]string
	limits            map[string]string
	resourceClaims    []K8sResourceClaim
	adoptRunning      bool
	gpuEnvVar         string
	gpuEnvValue       string
	vramRequiredMB    int64
	hostRAMRequiredMB int64
	startupTimeout    time.Duration
	shutdownTimeout   time.Duration
	healthPath        string
	healthInterval    time.Duration

	apiBaseURL string
	apiToken   string
	apiClient  *http.Client
	healthCl   *http.Client
	endpointFn func(podIP string, port int) string

	opMu       chan struct{}
	stateMu    sync.RWMutex
	state      State
	reconciled bool
	podIP      string
	port       int
	endpoint   string
}

var _ EngineDriver = (*K8sPodDriver)(nil)

// NewK8sPodDriver validates options and returns a k8s Pod driver.
func NewK8sPodDriver(opts K8sPodOptions) (*K8sPodDriver, error) {
	if strings.TrimSpace(opts.ID) == "" {
		return nil, errors.New("k8s_pod driver: id is required")
	}
	if strings.TrimSpace(opts.Image) == "" {
		return nil, errors.New("k8s_pod driver: image is required")
	}
	if opts.VRAMRequiredMB < 0 || opts.HostRAMRequiredMB < 0 {
		return nil, errors.New("k8s_pod driver: memory requirements must be >= 0")
	}
	if opts.Namespace == "" {
		opts.Namespace = "default"
	}
	if opts.PodName == "" {
		opts.PodName = sanitizePodName("vramsched-" + opts.ID)
	} else {
		opts.PodName = sanitizePodName(opts.PodName)
	}
	if opts.ContainerPort == 0 {
		opts.ContainerPort = 8000
	}
	if opts.ContainerPort < 1 || opts.ContainerPort > 65535 {
		return nil, errors.New("k8s_pod driver: container_port must be 1..65535")
	}
	if opts.StartupTimeout <= 0 {
		opts.StartupTimeout = 3 * time.Minute
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = 15 * time.Second
	}
	if opts.HealthPath == "" {
		opts.HealthPath = "/health"
	}
	if !strings.HasPrefix(opts.HealthPath, "/") {
		return nil, errors.New("k8s_pod driver: health path must start with /")
	}
	if opts.HealthInterval <= 0 {
		opts.HealthInterval = 500 * time.Millisecond
	}
	if opts.GPUEnvVar == "" {
		opts.GPUEnvVar = "NVIDIA_VISIBLE_DEVICES"
	}
	for _, vm := range opts.VolumeMounts {
		if strings.TrimSpace(vm.Name) == "" || !strings.HasPrefix(vm.MountPath, "/") {
			return nil, errors.New("k8s_pod driver: invalid volume mount")
		}
		sources := 0
		if strings.TrimSpace(vm.PVCName) != "" {
			sources++
		}
		if strings.TrimSpace(vm.HostPath) != "" {
			sources++
		}
		if vm.EmptyDir {
			sources++
		}
		if sources != 1 {
			return nil, errors.New("k8s_pod driver: volume mount requires exactly one of pvc, hostPath, or emptyDir")
		}
	}

	apiBaseURL := strings.TrimRight(opts.APIServerURL, "/")
	apiToken := ""
	apiClient := opts.APIClient
	if apiBaseURL == "" {
		cfg, err := resolveK8sConfig(opts.Kubeconfig)
		if err != nil {
			return nil, err
		}
		apiBaseURL = strings.TrimRight(cfg.Server, "/")
		apiToken = cfg.Token
		if apiClient == nil {
			apiClient = cfg.Client
		}
	}
	if apiClient == nil {
		apiClient = &http.Client{Timeout: 15 * time.Second}
	}
	healthCl := opts.HealthClient
	if healthCl == nil {
		healthCl = &http.Client{Timeout: 3 * time.Second}
	}
	endpointFn := opts.EndpointBuilder
	if endpointFn == nil {
		endpointFn = func(podIP string, port int) string {
			return "http://" + podIP + ":" + fmt.Sprintf("%d", port)
		}
	}

	return &K8sPodDriver{
		id:                opts.ID,
		namespace:         opts.Namespace,
		podName:           opts.PodName,
		image:             opts.Image,
		imagePullPolicy:   opts.ImagePullPolicy,
		command:           append([]string(nil), opts.Command...),
		args:              append([]string(nil), opts.Args...),
		env:               cloneStringMap(opts.Env),
		containerPort:     opts.ContainerPort,
		runtimeClass:      opts.RuntimeClass,
		nodeName:          opts.NodeName,
		priorityClassName: opts.PriorityClassName,
		serviceAccount:    opts.ServiceAccount,
		labels:            cloneStringMap(opts.Labels),
		volumeMounts:      append([]K8sVolumeMount(nil), opts.VolumeMounts...),
		requests:          cloneStringMap(opts.Requests),
		limits:            cloneStringMap(opts.Limits),
		resourceClaims:    append([]K8sResourceClaim(nil), opts.ResourceClaims...),
		adoptRunning:      opts.AdoptRunning,
		gpuEnvVar:         opts.GPUEnvVar,
		gpuEnvValue:       opts.GPUEnvValue,
		vramRequiredMB:    opts.VRAMRequiredMB,
		hostRAMRequiredMB: opts.HostRAMRequiredMB,
		startupTimeout:    opts.StartupTimeout,
		shutdownTimeout:   opts.ShutdownTimeout,
		healthPath:        opts.HealthPath,
		healthInterval:    opts.HealthInterval,
		apiBaseURL:        apiBaseURL,
		apiToken:          apiToken,
		apiClient:         apiClient,
		healthCl:          healthCl,
		endpointFn:        endpointFn,
		opMu:              make(chan struct{}, 1),
		state:             StateUnloaded,
	}, nil
}

func sanitizePodName(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		out = "vramsched-model"
	}
	if len(out) > 63 {
		out = strings.TrimRight(out[:63], "-")
	}
	return out
}

func (d *K8sPodDriver) ID() string                 { return d.id }
func (d *K8sPodDriver) VRAMRequiredMB() int64      { return d.vramRequiredMB }
func (d *K8sPodDriver) HostRAMRequiredMB() int64   { return d.hostRAMRequiredMB }
func (d *K8sPodDriver) IsPinned() bool             { return false }
func (d *K8sPodDriver) SupportsState(t State) bool { return t == StateUnloaded }

func (d *K8sPodDriver) getState() State {
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()
	return d.state
}

func (d *K8sPodDriver) setState(s State) {
	d.stateMu.Lock()
	d.state = s
	d.stateMu.Unlock()
}

func (d *K8sPodDriver) State(ctx context.Context) (State, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	default:
	}
	if d.adoptRunning {
		d.stateMu.RLock()
		needReconcile := !d.reconciled && d.state == StateUnloaded
		d.stateMu.RUnlock()
		if needReconcile {
			if err := d.lockOp(ctx); err == nil {
				d.stateMu.RLock()
				stillNeed := !d.reconciled && d.state == StateUnloaded
				d.stateMu.RUnlock()
				if stillNeed {
					_, _ = d.tryAdoptLocked(ctx)
					d.stateMu.Lock()
					d.reconciled = true
					d.stateMu.Unlock()
				}
				d.unlockOp()
			}
		}
	}
	return d.getState(), nil
}

func (d *K8sPodDriver) tryAdoptLocked(ctx context.Context) (string, bool) {
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	pod, found, err := d.getPod(probeCtx)
	if err != nil || !found {
		return "", false
	}
	if fatalPodReason(pod) != "" || pod.Status.Phase != "Running" || pod.Status.PodIP == "" {
		return "", false
	}
	endpoint := d.endpointFn(pod.Status.PodIP, d.containerPort)
	healthURL := strings.TrimRight(endpoint, "/") + d.healthPath
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, healthURL, nil)
	if err != nil {
		return "", false
	}
	resp, err := d.healthCl.Do(req)
	if err != nil {
		return "", false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", false
	}
	d.stateMu.Lock()
	d.podIP = pod.Status.PodIP
	d.port = d.containerPort
	d.endpoint = endpoint
	d.state = StateActive
	d.reconciled = true
	d.stateMu.Unlock()
	return endpoint, true
}

func (d *K8sPodDriver) Endpoint() string {
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()
	return d.endpoint
}

func (d *K8sPodDriver) lockOp(ctx context.Context) error {
	select {
	case d.opMu <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *K8sPodDriver) unlockOp() { <-d.opMu }

func (d *K8sPodDriver) podPath() string {
	return fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", url.PathEscape(d.namespace), url.PathEscape(d.podName))
}

func (d *K8sPodDriver) podsCollectionPath() string {
	return fmt.Sprintf("/api/v1/namespaces/%s/pods", url.PathEscape(d.namespace))
}

func (d *K8sPodDriver) doAPI(ctx context.Context, method, path, rawQuery string, body any) ([]byte, int, error) {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, 0, err
		}
		reader = bytes.NewReader(data)
	}
	u := d.apiBaseURL + path
	if rawQuery != "" {
		u += "?" + rawQuery
	}
	req, err := http.NewRequestWithContext(ctx, method, u, reader)
	if err != nil {
		return nil, 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if d.apiToken != "" {
		req.Header.Set("Authorization", "Bearer "+d.apiToken)
	}
	resp, err := d.apiClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return data, resp.StatusCode, nil
}

type k8sPodStatus struct {
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
	Status struct {
		Phase             string `json:"phase"`
		PodIP             string `json:"podIP"`
		ContainerStatuses []struct {
			State struct {
				Waiting *struct {
					Reason string `json:"reason"`
				} `json:"waiting"`
				Terminated *struct {
					ExitCode int    `json:"exitCode"`
					Reason   string `json:"reason"`
				} `json:"terminated"`
			} `json:"state"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

func (d *K8sPodDriver) getPod(ctx context.Context) (k8sPodStatus, bool, error) {
	data, status, err := d.doAPI(ctx, http.MethodGet, d.podPath(), "", nil)
	if err != nil {
		return k8sPodStatus{}, false, err
	}
	if status == http.StatusNotFound {
		return k8sPodStatus{}, false, nil
	}
	if status < 200 || status >= 300 {
		return k8sPodStatus{}, false, fmt.Errorf("k8s_pod driver %s: GET pod: HTTP %d: %s", d.id, status, strings.TrimSpace(string(data)))
	}
	var pod k8sPodStatus
	if err := json.Unmarshal(data, &pod); err != nil {
		return k8sPodStatus{}, false, fmt.Errorf("k8s_pod driver %s: decode pod: %w", d.id, err)
	}
	return pod, true, nil
}

func (d *K8sPodDriver) deletePod(ctx context.Context, graceSeconds int) error {
	query := fmt.Sprintf("gracePeriodSeconds=%d", graceSeconds)
	_, status, err := d.doAPI(ctx, http.MethodDelete, d.podPath(), query, nil)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound {
		return nil
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("k8s_pod driver %s: DELETE pod: HTTP %d", d.id, status)
	}
	return nil
}

func (d *K8sPodDriver) buildPodManifest() map[string]any {
	labels := map[string]string{
		"app.kubernetes.io/managed-by":   "vramsched",
		"vramsched.bismigel.dev/model":   sanitizePodName(d.id),
		"vramsched.bismigel.dev/managed": "true",
	}
	for k, v := range d.labels {
		labels[k] = v
	}
	envMap := make(map[string]string, len(d.env)+1)
	for k, v := range d.env {
		envMap[k] = v
	}
	if d.gpuEnvValue != "" {
		envMap[d.gpuEnvVar] = d.gpuEnvValue
	}
	envKeys := make([]string, 0, len(envMap))
	for k := range envMap {
		envKeys = append(envKeys, k)
	}
	sort.Strings(envKeys)
	env := make([]map[string]string, 0, len(envKeys))
	for _, k := range envKeys {
		env = append(env, map[string]string{"name": k, "value": envMap[k]})
	}

	mounts := make([]map[string]any, 0, len(d.volumeMounts))
	volumes := make([]map[string]any, 0, len(d.volumeMounts))
	for _, vm := range d.volumeMounts {
		mounts = append(mounts, map[string]any{
			"name":      vm.Name,
			"mountPath": vm.MountPath,
			"readOnly":  vm.ReadOnly,
		})
		vol := map[string]any{"name": vm.Name}
		switch {
		case vm.PVCName != "":
			vol["persistentVolumeClaim"] = map[string]any{"claimName": vm.PVCName}
		case vm.EmptyDir:
			vol["emptyDir"] = map[string]any{}
		default:
			vol["hostPath"] = map[string]any{"path": vm.HostPath}
		}
		volumes = append(volumes, vol)
	}

	container := map[string]any{
		"name":  "engine",
		"image": d.image,
		"ports": []map[string]any{{"containerPort": d.containerPort}},
	}
	if d.imagePullPolicy != "" {
		container["imagePullPolicy"] = d.imagePullPolicy
	}
	if len(d.command) > 0 {
		container["command"] = append([]string(nil), d.command...)
	}
	if len(d.args) > 0 {
		container["args"] = append([]string(nil), d.args...)
	}
	if len(env) > 0 {
		container["env"] = env
	}
	if len(mounts) > 0 {
		container["volumeMounts"] = mounts
	}
	if len(d.requests) > 0 || len(d.limits) > 0 {
		res := map[string]any{}
		if len(d.requests) > 0 {
			res["requests"] = cloneStringMap(d.requests)
		}
		if len(d.limits) > 0 {
			res["limits"] = cloneStringMap(d.limits)
		}
		container["resources"] = res
	}

	spec := map[string]any{
		"restartPolicy": "Never",
		"containers":    []map[string]any{container},
	}
	if d.runtimeClass != "" {
		spec["runtimeClassName"] = d.runtimeClass
	}
	if d.nodeName != "" {
		spec["nodeName"] = d.nodeName
	}
	if d.priorityClassName != "" {
		spec["priorityClassName"] = d.priorityClassName
	}
	if d.serviceAccount != "" {
		spec["serviceAccountName"] = d.serviceAccount
	}
	if len(volumes) > 0 {
		spec["volumes"] = volumes
	}
	if len(d.resourceClaims) > 0 {
		claims := make([]map[string]any, 0, len(d.resourceClaims))
		containerClaims := make([]map[string]any, 0, len(d.resourceClaims))
		for _, rc := range d.resourceClaims {
			claim := map[string]any{"name": rc.Name}
			if rc.ResourceClaimName != "" {
				claim["resourceClaimName"] = rc.ResourceClaimName
			} else {
				claim["resourceClaimTemplateName"] = rc.ResourceClaimTemplateName
			}
			claims = append(claims, claim)
			containerClaims = append(containerClaims, map[string]any{"name": rc.Name})
		}
		spec["resourceClaims"] = claims
		// Container resources.claims reference the pod-level claims by name (D29/T25).
		if res, ok := container["resources"].(map[string]any); ok {
			res["claims"] = containerClaims
		} else {
			container["resources"] = map[string]any{"claims": containerClaims}
		}
	}
	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      d.podName,
			"namespace": d.namespace,
			"labels":    labels,
		},
		"spec": spec,
	}
}

func (d *K8sPodDriver) createPod(ctx context.Context) error {
	manifest := d.buildPodManifest()
	data, status, err := d.doAPI(ctx, http.MethodPost, d.podsCollectionPath(), "", manifest)
	if err != nil {
		return err
	}
	if status == http.StatusConflict {
		// A stale pod with the same name survived cleanup; force delete and retry once.
		if derr := d.deletePodWithWait(ctx, 0, 5*time.Second); derr != nil {
			return derr
		}
		data, status, err = d.doAPI(ctx, http.MethodPost, d.podsCollectionPath(), "", manifest)
		if err != nil {
			return err
		}
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("k8s_pod driver %s: POST pod: HTTP %d: %s", d.id, status, strings.TrimSpace(string(data)))
	}
	return nil
}

func fatalPodReason(pod k8sPodStatus) string {
	switch pod.Status.Phase {
	case "Failed", "Succeeded":
		return fmt.Sprintf("pod phase %s", pod.Status.Phase)
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Waiting != nil {
			switch cs.State.Waiting.Reason {
			case "ImagePullBackOff", "ErrImagePull", "CreateContainerConfigError", "InvalidImageName", "CrashLoopBackOff":
				return "container waiting: " + cs.State.Waiting.Reason
			}
		}
		if cs.State.Terminated != nil {
			return fmt.Sprintf("container terminated: %s (exit %d)", cs.State.Terminated.Reason, cs.State.Terminated.ExitCode)
		}
	}
	return ""
}

// Acquire creates the Pod, waits for Running with a PodIP, then polls health
// until 2xx and returns the direct Pod endpoint.
func (d *K8sPodDriver) Acquire(ctx context.Context) (string, error) {
	if err := d.lockOp(ctx); err != nil {
		return "", err
	}
	defer d.unlockOp()

	if d.getState() == StateActive {
		d.stateMu.RLock()
		ep := d.endpoint
		ok := d.podIP != ""
		d.stateMu.RUnlock()
		if ok {
			return ep, nil
		}
	}
	if d.adoptRunning {
		if ep, ok := d.tryAdoptLocked(ctx); ok {
			return ep, nil
		}
	}

	d.setState(StateStarting)
	cleanup := func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), d.shutdownTimeout+2*time.Second)
		_ = d.deletePodWithWait(cleanCtx, 0, 5*time.Second)
		cancel()
		d.stateMu.Lock()
		d.podIP = ""
		d.port = 0
		d.endpoint = ""
		d.stateMu.Unlock()
		d.setState(StateUnloaded)
	}

	// Remove any stale pod with the same name before creating a fresh one.
	if err := d.deletePodWithWait(ctx, 0, 5*time.Second); err != nil {
		cleanup()
		return "", fmt.Errorf("k8s_pod driver %s: cleanup stale pod: %w", d.id, err)
	}
	if err := d.createPod(ctx); err != nil {
		cleanup()
		return "", fmt.Errorf("k8s_pod driver %s: create pod: %w", d.id, err)
	}

	startupCtx, cancel := context.WithTimeout(ctx, d.startupTimeout)
	defer cancel()

	podIP, err := d.waitPodRunning(startupCtx)
	if err != nil {
		cleanup()
		return "", err
	}
	endpoint := d.endpointFn(podIP, d.containerPort)
	d.stateMu.Lock()
	d.podIP = podIP
	d.port = d.containerPort
	d.endpoint = endpoint
	d.stateMu.Unlock()

	if err := d.waitHealthy(startupCtx, endpoint); err != nil {
		cleanup()
		return "", fmt.Errorf("k8s_pod driver %s: health check failed: %w", d.id, err)
	}

	d.setState(StateActive)
	return endpoint, nil
}

func (d *K8sPodDriver) waitPodRunning(ctx context.Context) (string, error) {
	probe := func() (string, bool, error) {
		pod, found, err := d.getPod(ctx)
		if err != nil {
			return "", false, err
		}
		if !found {
			return "", false, fmt.Errorf("pod %s disappeared before becoming Running", d.podName)
		}
		if reason := fatalPodReason(pod); reason != "" {
			return "", false, fmt.Errorf("pod %s failed: %s", d.podName, reason)
		}
		if pod.Status.Phase == "Running" && pod.Status.PodIP != "" {
			return pod.Status.PodIP, true, nil
		}
		return "", false, nil
	}
	ticker := time.NewTicker(d.healthInterval)
	defer ticker.Stop()
	for {
		ip, ready, err := probe()
		if err != nil {
			return "", fmt.Errorf("k8s_pod driver %s: %w", d.id, err)
		}
		if ready {
			return ip, nil
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("k8s_pod driver %s: waiting for pod %s: %w", d.id, d.podName, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (d *K8sPodDriver) waitHealthy(ctx context.Context, endpoint string) error {
	url := strings.TrimRight(endpoint, "/") + d.healthPath
	probe := func() (bool, error) {
		// Re-check pod status so OOMKilled / CrashLoop containers fail fast.
		pod, found, perr := d.getPod(ctx)
		if perr == nil {
			if !found {
				return false, fmt.Errorf("pod %s disappeared during health check", d.podName)
			}
			if reason := fatalPodReason(pod); reason != "" {
				return false, fmt.Errorf("pod %s failed: %s", d.podName, reason)
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return false, nil
		}
		resp, err := d.healthCl.Do(req)
		if err != nil {
			return false, nil
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		return resp.StatusCode >= 200 && resp.StatusCode < 300, nil
	}
	ticker := time.NewTicker(d.healthInterval)
	defer ticker.Stop()
	for {
		ok, err := probe()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (d *K8sPodDriver) deletePodWithWait(ctx context.Context, graceSeconds int, maxWait time.Duration) error {
	if err := d.deletePod(ctx, graceSeconds); err != nil {
		return err
	}
	waitCtx, cancel := context.WithTimeout(ctx, maxWait)
	defer cancel()
	probe := func() (bool, error) {
		_, found, err := d.getPod(waitCtx)
		if err != nil {
			return false, err
		}
		return !found, nil
	}
	if gone, err := probe(); err == nil && gone {
		return nil
	}
	ticker := time.NewTicker(d.healthInterval)
	defer ticker.Stop()
	for {
		select {
		case <-waitCtx.Done():
			return nil // best effort: deletion was accepted
		case <-ticker.C:
			gone, err := probe()
			if err == nil && gone {
				return nil
			}
		}
	}
}

// Release deletes the Pod and waits until it is gone.
func (d *K8sPodDriver) Release(ctx context.Context, target State) error {
	if err := d.lockOp(ctx); err != nil {
		return err
	}
	defer d.unlockOp()

	if target != StateUnloaded {
		return fmt.Errorf("%w: k8s_pod driver %s only supports Unloaded, got %s", ErrUnsupportedTarget, d.id, target)
	}
	from := d.getState()
	if from == StateUnloaded {
		return nil
	}
	d.setState(StateStopping)
	grace := int(d.shutdownTimeout.Seconds())
	if err := d.deletePod(ctx, grace); err != nil {
		d.setState(from)
		return err
	}
	waitCtx, cancel := context.WithTimeout(ctx, d.shutdownTimeout+2*time.Second)
	defer cancel()
	ticker := time.NewTicker(d.healthInterval)
	defer ticker.Stop()
	for {
		_, found, err := d.getPod(waitCtx)
		if err == nil && !found {
			break
		}
		select {
		case <-waitCtx.Done():
			if err != nil {
				return err
			}
			return waitCtx.Err()
		case <-ticker.C:
		}
	}
	d.stateMu.Lock()
	d.podIP = ""
	d.port = 0
	d.endpoint = ""
	d.stateMu.Unlock()
	d.setState(StateUnloaded)
	return nil
}

// Close deletes any running Pod. Safe to call multiple times.
func (d *K8sPodDriver) Close(ctx context.Context) error {
	if d.getState() == StateUnloaded {
		return nil
	}
	return d.Release(ctx, StateUnloaded)
}

type k8sClientConfig struct {
	Server string
	Token  string
	Client *http.Client
}

type kubeconfigFile struct {
	CurrentContext string `yaml:"current-context"`
	Clusters       []struct {
		Name    string `yaml:"name"`
		Cluster struct {
			Server                   string `yaml:"server"`
			CertificateAuthority     string `yaml:"certificate-authority"`
			CertificateAuthorityData string `yaml:"certificate-authority-data"`
			InsecureSkipTLSVerify    bool   `yaml:"insecure-skip-tls-verify"`
		} `yaml:"cluster"`
	} `yaml:"clusters"`
	Users []struct {
		Name string `yaml:"name"`
		User struct {
			Token                 string `yaml:"token"`
			TokenFile             string `yaml:"tokenFile"`
			ClientCertificate     string `yaml:"client-certificate"`
			ClientCertificateData string `yaml:"client-certificate-data"`
			ClientKey             string `yaml:"client-key"`
			ClientKeyData         string `yaml:"client-key-data"`
		} `yaml:"user"`
	} `yaml:"users"`
	Contexts []struct {
		Name    string `yaml:"name"`
		Context struct {
			Cluster string `yaml:"cluster"`
			User    string `yaml:"user"`
		} `yaml:"context"`
	} `yaml:"contexts"`
}

func resolveK8sConfig(kubeconfigPath string) (k8sClientConfig, error) {
	if kubeconfigPath != "" {
		return loadKubeconfig(kubeconfigPath)
	}
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		if path := os.Getenv("KUBECONFIG"); path != "" {
			return loadKubeconfig(path)
		}
		return k8sClientConfig{}, errors.New("k8s_pod driver: no in-cluster env (KUBERNETES_SERVICE_HOST/PORT), KUBECONFIG, or k8s_pod.kubeconfig")
	}
	tokenBytes, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
	if err != nil {
		return k8sClientConfig{}, fmt.Errorf("k8s_pod driver: read service account token: %w", err)
	}
	caBytes, _ := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if len(caBytes) > 0 {
		pool := x509.NewCertPool()
		if pool.AppendCertsFromPEM(caBytes) {
			tlsCfg.RootCAs = pool
		}
	}
	transport := &http.Transport{TLSClientConfig: tlsCfg}
	return k8sClientConfig{
		Server: "https://" + host + ":" + port,
		Token:  strings.TrimSpace(string(tokenBytes)),
		Client: &http.Client{Timeout: 15 * time.Second, Transport: transport},
	}, nil
}

func loadKubeconfig(path string) (k8sClientConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return k8sClientConfig{}, fmt.Errorf("k8s_pod driver: read kubeconfig %s: %w", path, err)
	}
	var kc kubeconfigFile
	if err := yaml.Unmarshal(data, &kc); err != nil {
		return k8sClientConfig{}, fmt.Errorf("k8s_pod driver: parse kubeconfig %s: %w", path, err)
	}
	clusterName, userName := "", ""
	if kc.CurrentContext == "" && len(kc.Contexts) > 0 {
		clusterName = kc.Contexts[0].Context.Cluster
		userName = kc.Contexts[0].Context.User
	} else {
		found := false
		for _, ctx := range kc.Contexts {
			if ctx.Name == kc.CurrentContext {
				clusterName = ctx.Context.Cluster
				userName = ctx.Context.User
				found = true
				break
			}
		}
		if !found && len(kc.Contexts) > 0 {
			clusterName = kc.Contexts[0].Context.Cluster
			userName = kc.Contexts[0].Context.User
		}
	}
	var clusterServer, caFile, caData string
	var insecure bool
	for _, cl := range kc.Clusters {
		if clusterName == "" || cl.Name == clusterName {
			clusterServer = cl.Cluster.Server
			caFile = cl.Cluster.CertificateAuthority
			caData = cl.Cluster.CertificateAuthorityData
			insecure = cl.Cluster.InsecureSkipTLSVerify
			break
		}
	}
	if clusterServer == "" && len(kc.Clusters) > 0 {
		clusterServer = kc.Clusters[0].Cluster.Server
		caFile = kc.Clusters[0].Cluster.CertificateAuthority
		caData = kc.Clusters[0].Cluster.CertificateAuthorityData
		insecure = kc.Clusters[0].Cluster.InsecureSkipTLSVerify
	}
	if clusterServer == "" {
		return k8sClientConfig{}, errors.New("k8s_pod driver: kubeconfig has no cluster server")
	}

	var token, certFile, certData, keyFile, keyData string
	for _, u := range kc.Users {
		if userName == "" || u.Name == userName {
			token = u.User.Token
			if token == "" && u.User.TokenFile != "" {
				if b, err := os.ReadFile(u.User.TokenFile); err == nil {
					token = strings.TrimSpace(string(b))
				}
			}
			certFile = u.User.ClientCertificate
			certData = u.User.ClientCertificateData
			keyFile = u.User.ClientKey
			keyData = u.User.ClientKeyData
			break
		}
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: insecure}
	baseDir := strings.TrimSuffix(path, "/"+pathBase(path))
	resolveFile := func(p string) string {
		if p == "" || strings.HasPrefix(p, "/") {
			return p
		}
		return baseDir + "/" + p
	}
	if caData != "" {
		if pem, err := base64.StdEncoding.DecodeString(caData); err == nil {
			pool := x509.NewCertPool()
			if pool.AppendCertsFromPEM(pem) {
				tlsCfg.RootCAs = pool
			}
		}
	} else if caFile != "" {
		if pem, err := os.ReadFile(resolveFile(caFile)); err == nil {
			pool := x509.NewCertPool()
			if pool.AppendCertsFromPEM(pem) {
				tlsCfg.RootCAs = pool
			}
		}
	}
	var certPEM, keyPEM []byte
	if certData != "" {
		certPEM, _ = base64.StdEncoding.DecodeString(certData)
	} else if certFile != "" {
		certPEM, _ = os.ReadFile(resolveFile(certFile))
	}
	if keyData != "" {
		keyPEM, _ = base64.StdEncoding.DecodeString(keyData)
	} else if keyFile != "" {
		keyPEM, _ = os.ReadFile(resolveFile(keyFile))
	}
	if len(certPEM) > 0 && len(keyPEM) > 0 {
		if cert, err := tls.X509KeyPair(certPEM, keyPEM); err == nil {
			tlsCfg.Certificates = []tls.Certificate{cert}
		}
	}
	transport := &http.Transport{TLSClientConfig: tlsCfg}
	return k8sClientConfig{
		Server: clusterServer,
		Token:  token,
		Client: &http.Client{Timeout: 15 * time.Second, Transport: transport},
	}, nil
}

func pathBase(p string) string {
	idx := strings.LastIndex(p, "/")
	if idx < 0 {
		return p
	}
	return p[idx+1:]
}
