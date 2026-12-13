package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"time"
)

const (
	composeServiceLabel = "com.docker.compose.service"
	composeProjectLabel = "com.docker.compose.project"
	stopGraceSeconds    = 5
	dockerTimeout       = 30 * time.Second
)

var ErrNoContainer = errors.New("no container found for the service")

type Docker struct {
	base    string
	client  *http.Client
	project string
}

func NewDocker(base string, client *http.Client) *Docker {
	return &Docker{
		base:   base,
		client: client,
	}
}

func NewDockerSocket(path string) *Docker {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer

			return dialer.DialContext(ctx, "unix", path)
		},
	}

	return NewDocker("http://docker", &http.Client{
		Transport: transport,
		Timeout:   dockerTimeout,
	})
}

func (d *Docker) DetectProject(ctx context.Context, container string) error {
	var inspected struct {
		Config struct {
			Labels map[string]string `json:"Labels"`
		} `json:"Config"`
	}

	if err := d.getJSON(ctx, "/containers/"+url.PathEscape(container)+"/json", &inspected); err != nil {
		return err
	}

	d.project = inspected.Config.Labels[composeProjectLabel]

	return nil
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

func (d *Docker) containerID(ctx context.Context, service string) (string, error) {
	labels := []string{composeServiceLabel + "=" + service}
	if d.project != "" {
		labels = append(labels, composeProjectLabel+"="+d.project)
	}

	filters, err := json.Marshal(map[string][]string{"label": labels})
	if err != nil {
		return "", err
	}

	var containers []struct {
		ID string `json:"Id"`
	}

	path := "/containers/json?all=1&filters=" + url.QueryEscape(string(filters))
	if err := d.getJSON(ctx, path, &containers); err != nil {
		return "", err
	}

	if len(containers) == 0 {
		return "", fmt.Errorf("%w: %s", ErrNoContainer, service)
	}

	return containers[0].ID, nil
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
