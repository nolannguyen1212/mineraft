package monitor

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
	nodeLabel           = "mineraft.service"
	composeServiceLabel = "com.docker.compose.service"
	composeProjectLabel = "com.docker.compose.project"
	stopGraceSeconds    = 5
	dockerTimeout       = 30 * time.Second
)

var ErrNoContainer = errors.New("no container found for the node")

type NodeSettings struct {
	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
	RPCTimeout        time.Duration
}

type Docker struct {
	base     string
	client   *http.Client
	settings NodeSettings
	image    string
	network  string
	project  string
}

func NewDocker(base string, client *http.Client, settings NodeSettings) *Docker {
	return &Docker{
		base:     base,
		client:   client,
		settings: settings,
	}
}

func NewDockerSocket(path string, settings NodeSettings) *Docker {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer

			return dialer.DialContext(ctx, "unix", path)
		},
	}

	return NewDocker("http://docker", &http.Client{
		Transport: transport,
		Timeout:   dockerTimeout,
	}, settings)
}

func (d *Docker) Prepare(ctx context.Context, container string) error {
	var inspected struct {
		Config struct {
			Image  string            `json:"Image"`
			Labels map[string]string `json:"Labels"`
		} `json:"Config"`
		NetworkSettings struct {
			Networks map[string]json.RawMessage `json:"Networks"`
		} `json:"NetworkSettings"`
	}

	if err := d.getJSON(ctx, "/containers/"+url.PathEscape(container)+"/json", &inspected); err != nil {
		return err
	}

	for name := range inspected.NetworkSettings.Networks {
		d.network = name
		break
	}

	if d.network == "" {
		return fmt.Errorf("container %s is not on a network", container)
	}

	d.image = inspected.Config.Image
	d.project = inspected.Config.Labels[composeProjectLabel]

	return nil
}

func (d *Docker) Add(ctx context.Context, service string, peers []Peer) error {
	if d.image == "" {
		return errors.New("docker is not prepared: the image and network of this container are unknown")
	}

	body, err := json.Marshal(map[string]any{
		"Image": d.image,
		"Env":   nodeEnv(service, peers, d.settings),
		"Labels": map[string]string{
			nodeLabel:           service,
			composeServiceLabel: service,
			composeProjectLabel: d.project,
		},
		"Volumes": map[string]struct{}{"/data": {}},
		"HostConfig": map[string]any{
			"NetworkMode": d.network,
		},
		"NetworkingConfig": map[string]any{
			"EndpointsConfig": map[string]any{
				d.network: map[string]any{"Aliases": []string{service}},
			},
		},
	})
	if err != nil {
		return err
	}

	var created struct {
		ID string `json:"Id"`
	}

	if err := d.send(ctx, http.MethodPost, "/containers/create?name="+url.QueryEscape(service), body, &created, http.StatusCreated); err != nil {
		return err
	}

	return d.post(ctx, "/containers/"+created.ID+"/start")
}

func (d *Docker) Stop(ctx context.Context, service string) error {
	id, err := d.containerID(ctx, service)
	if err != nil {
		return err
	}

	return d.post(ctx, fmt.Sprintf("/containers/%s/stop?t=%d", id, stopGraceSeconds))
}

func (d *Docker) Start(ctx context.Context, service string) error {
	id, err := d.containerID(ctx, service)
	if err != nil {
		return err
	}

	return d.post(ctx, "/containers/"+id+"/start")
}

func (d *Docker) Cleanup(ctx context.Context) error {
	ids, err := d.list(ctx, nodeLabel)
	if err != nil {
		return err
	}

	var errs []error

	for _, id := range ids {
		errs = append(errs, d.remove(ctx, id))
	}

	return errors.Join(errs...)
}

func (d *Docker) containerID(ctx context.Context, service string) (string, error) {
	ids, err := d.list(ctx, nodeLabel+"="+service)
	if err != nil {
		return "", err
	}

	if len(ids) == 0 {
		return "", fmt.Errorf("%w: %s", ErrNoContainer, service)
	}

	return ids[0], nil
}

func (d *Docker) list(ctx context.Context, label string) ([]string, error) {
	filters, err := json.Marshal(map[string][]string{"label": {label}})
	if err != nil {
		return nil, err
	}

	var containers []struct {
		ID string `json:"Id"`
	}

	if err := d.getJSON(ctx, "/containers/json?all=1&filters="+url.QueryEscape(string(filters)), &containers); err != nil {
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

	return []string{
		"NODE_ID=" + service,
		"PEERS=" + strings.Join(entries, ","),
		"DATA_DIR=/data",
		"DEBUG_ADDR=:" + DebugPort,
		"ELECTION_TIMEOUT=" + settings.ElectionTimeout.String(),
		"HEARTBEAT_INTERVAL=" + settings.HeartbeatInterval.String(),
		"RPC_TIMEOUT=" + settings.RPCTimeout.String(),
	}
}

func (d *Docker) getJSON(ctx context.Context, path string, target any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.base+path, nil)
	if err != nil {
		return err
	}

	resp, err := d.client.Do(req)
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

func (d *Docker) post(ctx context.Context, path string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.base+path, nil)
	if err != nil {
		return err
	}

	resp, err := d.client.Do(req)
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

func (d *Docker) send(ctx context.Context, method, path string, body []byte, target any, want int) error {
	req, err := http.NewRequestWithContext(ctx, method, d.base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := d.client.Do(req)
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

func (d *Docker) remove(ctx context.Context, id string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, d.base+"/containers/"+id+"?force=true&v=true", nil)
	if err != nil {
		return err
	}

	resp, err := d.client.Do(req)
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
