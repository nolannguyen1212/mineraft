package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	PeerPort = "8080"

	nodeLabel           = "mineraft.service"
	composeServiceLabel = "com.docker.compose.service"
	composeProjectLabel = "com.docker.compose.project"
	stopGraceSeconds    = 5
	engineTimeout       = 30 * time.Second
)

var ErrNoContainer = errors.New("no container found for the node")

type Peer struct {
	ID   string
	Addr string
}

type NodeSettings struct {
	DebugAddr         string
	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
	RPCTimeout        time.Duration
}

type Engine struct {
	base     string
	client   *http.Client
	settings NodeSettings
	image    string
	network  string
	project  string
}

func New(base string, client *http.Client, settings NodeSettings) *Engine {
	return &Engine{
		base:     base,
		client:   client,
		settings: settings,
	}
}

func NewSocket(path string, settings NodeSettings) *Engine {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer

			return dialer.DialContext(ctx, "unix", path)
		},
	}

	return New("http://docker", &http.Client{
		Transport: transport,
		Timeout:   engineTimeout,
	}, settings)
}

func (e *Engine) Prepare(ctx context.Context, container string) error {
	var inspected struct {
		Config struct {
			Image  string            `json:"Image"`
			Labels map[string]string `json:"Labels"`
		} `json:"Config"`
		NetworkSettings struct {
			Networks map[string]json.RawMessage `json:"Networks"`
		} `json:"NetworkSettings"`
	}

	if err := e.getJSON(ctx, "/containers/"+url.PathEscape(container)+"/json", &inspected); err != nil {
		return err
	}

	for name := range inspected.NetworkSettings.Networks {
		e.network = name
		break
	}

	if e.network == "" {
		return fmt.Errorf("container %s is not on a network", container)
	}

	e.image = inspected.Config.Image
	e.project = inspected.Config.Labels[composeProjectLabel]

	return nil
}

func (e *Engine) Add(ctx context.Context, service string, peers []Peer) error {
	if e.image == "" {
		return errors.New("docker is not prepared: the image and network of this container are unknown")
	}

	body, err := json.Marshal(map[string]any{
		"Image": e.image,
		"Env":   nodeEnv(service, peers, e.settings),
		"Labels": map[string]string{
			nodeLabel:           service,
			composeServiceLabel: service,
			composeProjectLabel: e.project,
		},
		"Volumes": map[string]struct{}{"/data": {}},
		"HostConfig": map[string]any{
			"NetworkMode": e.network,
		},
		"NetworkingConfig": map[string]any{
			"EndpointsConfig": map[string]any{
				e.network: map[string]any{"Aliases": []string{service}},
			},
		},
	})
	if err != nil {
		return err
	}

	var created struct {
		ID string `json:"Id"`
	}

	if err := e.send(ctx, http.MethodPost, "/containers/create?name="+url.QueryEscape(service), body, &created, http.StatusCreated); err != nil {
		return err
	}

	return e.post(ctx, "/containers/"+created.ID+"/start")
}

func (e *Engine) Stop(ctx context.Context, service string) error {
	id, err := e.containerID(ctx, service)
	if err != nil {
		return err
	}

	return e.post(ctx, fmt.Sprintf("/containers/%s/stop?t=%d", id, stopGraceSeconds))
}

func (e *Engine) Start(ctx context.Context, service string) error {
	id, err := e.containerID(ctx, service)
	if err != nil {
		return err
	}

	return e.post(ctx, "/containers/"+id+"/start")
}

func (e *Engine) Cleanup(ctx context.Context) error {
	ids, err := e.list(ctx, nodeLabel)
	if err != nil {
		return err
	}

	var errs []error

	for _, id := range ids {
		errs = append(errs, e.remove(ctx, id))
	}

	return errors.Join(errs...)
}

func (e *Engine) containerID(ctx context.Context, service string) (string, error) {
	ids, err := e.list(ctx, nodeLabel+"="+service)
	if err != nil {
		return "", err
	}

	if len(ids) == 0 {
		return "", fmt.Errorf("%w: %s", ErrNoContainer, service)
	}

	return ids[0], nil
}

func (e *Engine) list(ctx context.Context, label string) ([]string, error) {
	filters, err := json.Marshal(map[string][]string{"label": {label}})
	if err != nil {
		return nil, err
	}

	var containers []struct {
		ID string `json:"Id"`
	}

	if err := e.getJSON(ctx, "/containers/json?all=1&filters="+url.QueryEscape(string(filters)), &containers); err != nil {
		return nil, err
	}

	ids := make([]string, 0, len(containers))
	for _, container := range containers {
		ids = append(ids, container.ID)
	}

	return ids, nil
}

func nodeEnv(service string, peers []Peer, settings NodeSettings) []string {
	entries := make([]string, 0, len(peers))

	for _, peer := range peers {
		if peer.ID != service {
			entries = append(entries, peer.ID+"="+peer.Addr)
		}
	}

	env := []string{
		"NODE_ID=" + service,
		"PEERS=" + strings.Join(entries, ","),
		"DATA_DIR=/data",
	}

	if settings.DebugAddr != "" {
		env = append(env, "DEBUG_ADDR="+settings.DebugAddr)
	}

	if settings.ElectionTimeout > 0 {
		env = append(env, "ELECTION_TIMEOUT="+settings.ElectionTimeout.String())
	}

	if settings.HeartbeatInterval > 0 {
		env = append(env, "HEARTBEAT_INTERVAL="+settings.HeartbeatInterval.String())
	}

	if settings.RPCTimeout > 0 {
		env = append(env, "RPC_TIMEOUT="+settings.RPCTimeout.String())
	}

	return env
}

func (e *Engine) getJSON(ctx context.Context, path string, target any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.base+path, nil)
	if err != nil {
		return err
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("docker answered %d for GET %s", resp.StatusCode, path)
	}

	return json.NewDecoder(resp.Body).Decode(target)
}

func (e *Engine) post(ctx context.Context, path string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.base+path, nil)
	if err != nil {
		return err
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotModified {
		return fmt.Errorf("docker answered %d for POST %s", resp.StatusCode, path)
	}

	return nil
}

func (e *Engine) send(ctx context.Context, method, path string, body []byte, target any, want int) error {
	req, err := http.NewRequestWithContext(ctx, method, e.base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != want {
		return fmt.Errorf("docker answered %d for %s %s", resp.StatusCode, method, path)
	}

	return json.NewDecoder(resp.Body).Decode(target)
}

func (e *Engine) remove(ctx context.Context, id string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, e.base+"/containers/"+id+"?force=true&v=true", nil)
	if err != nil {
		return err
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("docker answered %d for DELETE /containers/%s", resp.StatusCode, id)
	}

	return nil
}
