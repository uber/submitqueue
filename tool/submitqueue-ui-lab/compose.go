// Copyright (c) 2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"gopkg.in/yaml.v3"
)

const (
	privateNetwork          = "private"
	edgeNetwork             = "edge"
	webService              = "web-service"
	mysqlImage              = "mysql"
	bridgeIPv4Mode          = "com.docker.network.bridge.gateway_mode_ipv4"
	bridgeHostBind          = "com.docker.network.bridge.host_binding_ipv4"
	bridgeInhibitIPv4       = "com.docker.network.bridge.inhibit_ipv4"
	bridgeTrustedInterfaces = "com.docker.network.bridge.trusted_host_interfaces"
	identityMount           = "/run/submitqueue-ui-lab/generation"
)

var labServices = []string{"mysql-app", "mysql-queue", "gateway-service", "orchestrator-service", "runway-service", webService}

type composeFile struct {
	Services map[string]composeService `json:"services"`
	Networks map[string]composeNetwork `json:"networks"`
	Volumes  map[string]composeVolume  `json:"volumes"`
}

type composeService struct {
	Image      string                     `json:"image"`
	PullPolicy string                     `json:"pull_policy,omitempty"`
	User       string                     `json:"user,omitempty"`
	Env        map[string]string          `json:"environment,omitempty"`
	Labels     map[string]string          `json:"labels,omitempty"`
	Health     json.RawMessage            `json:"healthcheck,omitempty"`
	DependsOn  json.RawMessage            `json:"depends_on,omitempty"`
	Networks   map[string]json.RawMessage `json:"networks"`
	Mounts     []composeMount             `json:"volumes,omitempty"`
	Ports      []composePort              `json:"ports,omitempty"`
}

type composeMount struct {
	Type     string       `json:"type"`
	Source   string       `json:"source"`
	Target   string       `json:"target"`
	ReadOnly bool         `json:"read_only,omitempty"`
	Bind     *composeBind `json:"bind,omitempty"`
}

type composeBind struct {
	CreateHostPath bool `json:"create_host_path"`
}

type composePort struct {
	Target    int    `json:"target"`
	HostIP    string `json:"host_ip,omitempty"`
	Published string `json:"published"`
	Protocol  string `json:"protocol"`
}

type composeNetwork struct {
	Driver     string            `json:"driver"`
	Internal   bool              `json:"internal"`
	EnableIPv6 bool              `json:"enable_ipv6"`
	Labels     map[string]string `json:"labels"`
	Options    map[string]string `json:"driver_opts"`
}

type composeVolume struct {
	Labels map[string]string `json:"labels"`
}

func bindMount(dir, name, target string, readOnly bool) composeMount {
	return composeMount{Type: "bind", Source: filepath.Join(dir, name), Target: target, ReadOnly: readOnly, Bind: &composeBind{}}
}

func volumeMount(name, target string) composeMount {
	return composeMount{Type: "volume", Source: name, Target: target}
}

func renderSourceCompose(ctx context.Context, d dockerClient, root, dir string, m manifest, token string) (composeFile, error) {
	var selected composeFile
	sourceFiles := []string{"docker-compose.yml", "docker-compose.git.yml", "docker-compose.web.yml"}
	args := []string{"--env-file", os.DevNull, "--project-directory", dir, "--project-name", m.ID}
	for _, filename := range sourceFiles {
		original, err := regularSourceFile(root, filepath.Join("service", "submitqueue", filename))
		if err != nil {
			return selected, err
		}
		copy := filepath.Join(dir, "source-compose", filename)
		if err := stageFile(original, copy); err != nil {
			return selected, err
		}
		args = append(args, "-f", copy)
	}
	args = append(args, "config", "--format", "json")
	env := []string{
		"REPO_ROOT=" + filepath.Join(dir, "build"), "SQ_DOCKER_IMAGE_PREFIX=" + m.ID,
		"SQ_PROVIDER_CONFIG_DIR=" + filepath.Join(dir, "providers"), "SQ_GIT_SANDBOX_DIR=" + filepath.Join(dir, "git"),
		"SQ_CONSUMER_GATE_DIR=" + filepath.Join(dir, "gates"), "SQ_QUEUE_PAUSE_DIR=" + filepath.Join(dir, "pause"),
		"MQ_TENANTS=" + labQueue, "SUBMITQUEUE_WEB_TOKEN=" + token,
	}
	data, err := d.composeOutput(ctx, dir, env, args...)
	if err != nil {
		return selected, fmt.Errorf("selected Compose inputs are incompatible: %w", err)
	}
	if err := json.Unmarshal(data, &selected); err != nil {
		return selected, err
	}
	return selected, nil
}

func labCompose(selected composeFile, dir string, m manifest, token string, rootless bool) (composeFile, error) {
	labels := map[string]string{generationLabel: m.Generation}
	p := composeFile{
		Services: selected.Services,
		Networks: map[string]composeNetwork{
			privateNetwork: {Driver: "bridge", Internal: true, Labels: labels, Options: map[string]string{bridgeIPv4Mode: "nat", bridgeInhibitIPv4: "true"}},
			edgeNetwork:    {Driver: "bridge", Labels: labels, Options: map[string]string{bridgeIPv4Mode: "nat", bridgeHostBind: "0.0.0.0"}},
		},
		Volumes: map[string]composeVolume{},
	}
	if len(p.Services) != len(labServices) {
		return p, errors.New("unexpected services in the selected Compose revision")
	}
	for _, name := range []string{"mysql-app-data", "mysql-queue-data", "runway-checkouts", "orchestrator-changerepos"} {
		p.Volumes[name] = composeVolume{Labels: labels}
	}
	uid := fmt.Sprintf("%d:%d", os.Geteuid(), os.Getegid())
	if rootless {
		uid = "0:0"
	}
	for _, name := range labServices {
		s, ok := p.Services[name]
		if !ok {
			return p, fmt.Errorf("selected Compose revision is missing %s", name)
		}
		s.Labels, s.Networks = labels, map[string]json.RawMessage{privateNetwork: nil}
		s.PullPolicy = "never"
		s.Ports, s.Mounts = nil, nil
		s.User = ""
		switch name {
		case "mysql-app", "mysql-queue":
			if !strings.HasPrefix(s.Image, "mysql:8.0") || len(s.Health) == 0 {
				return p, errors.New("selected Compose revision must declare health-checked MySQL 8.0")
			}
			s.Image = labImage(m.ID, mysqlImage)
			s.Env = map[string]string{"MYSQL_ROOT_PASSWORD": "root", "MYSQL_DATABASE": "submitqueue", "MYSQL_INITDB_SKIP_TZINFO": "1"}
			s.Mounts = []composeMount{volumeMount(name+"-data", "/var/lib/mysql"), bindMount(dir, "schema/"+name, "/docker-entrypoint-initdb.d", true)}
		case webService:
			s.Env = map[string]string{
				"PORT": "3000", "HOSTNAME": "0.0.0.0", "SUBMITQUEUE_WEB_TOKEN": token,
				"SUBMITQUEUE_GATEWAY_URL": "http://gateway-service:8080", "SUBMITQUEUE_GATEWAY_ALLOW_PLAINTEXT": "true",
			}
			s.Image = labImage(m.ID, name)
			s.Ports = []composePort{{Target: 3000, Published: "0", Protocol: "tcp"}}
			s.Networks[edgeNetwork] = nil
		default:
			s.Image, s.User = labImage(m.ID, name), uid
			s.Env = map[string]string{
				"PORT": ":8080", "CONSUMER_GATE_DIR": "/var/submitqueue/consumergate", "MQ_TENANTS": labQueue,
				"QUEUE_MYSQL_DSN": "root:root@tcp(mysql-queue:3306)/submitqueue?parseTime=true", "HOSTNAME": name,
			}
			s.Mounts = []composeMount{bindMount(dir, "gates", "/var/submitqueue/consumergate", false)}
			if name != "runway-service" {
				s.Env["MYSQL_DSN"] = "root:root@tcp(mysql-app:3306)/submitqueue?parseTime=true"
			}
			switch name {
			case "gateway-service":
				s.Env["QUEUE_CONFIG_PATH"] = "/app/queues.yaml"
				s.Mounts = append(s.Mounts, bindMount(dir, "client", clientMount, true), bindMount(dir, "generation", identityMount, true))
			case "orchestrator-service":
				s.Env["PROFILES_CONFIG_PATH"] = "/etc/submitqueue/profiles.yaml"
				s.Mounts = append(s.Mounts, bindMount(dir, "providers", "/etc/submitqueue", true), bindMount(dir, "git", "/srv/git", true), volumeMount("orchestrator-changerepos", "/var/submitqueue/changerepos"))
			case "runway-service":
				s.Env["MERGE_CONFIG_PATH"] = "/etc/submitqueue/merge.yaml"
				s.Mounts = append(s.Mounts, bindMount(dir, "providers", "/etc/submitqueue", true), bindMount(dir, "git", "/srv/git", false), volumeMount("runway-checkouts", "/var/runway/checkouts"))
			}
		}
		p.Services[name] = s
	}
	return p, verifyComposeIsolation(p, m.Generation)
}

func verifyComposeIsolation(c composeFile, generation string) error {
	p, e := c.Networks[privateNetwork], c.Networks[edgeNetwork]
	if len(c.Networks) != 2 || !p.Internal || e.Internal || p.EnableIPv6 || e.EnableIPv6 || p.Driver != "bridge" || e.Driver != "bridge" ||
		!privateBridgePolicy(p.Options) || !webBridgePolicy(e.Options) ||
		p.Labels[generationLabel] != generation || e.Labels[generationLabel] != generation {
		return errors.New("effective lab network configuration is not isolated")
	}
	if len(c.Services) != len(labServices) {
		return errors.New("effective Compose service set does not match the lab")
	}
	for _, service := range labServices {
		s := c.Services[service]
		if _, ok := s.Networks[privateNetwork]; !ok || s.Labels[generationLabel] != generation {
			return errors.New("lab service lacks private network or generation ownership")
		}
		if service != webService {
			if len(s.Ports) != 0 || len(s.Networks) != 1 {
				return fmt.Errorf("%s escapes the private network", service)
			}
			continue
		}
		if _, ok := s.Networks[edgeNetwork]; !ok || len(s.Networks) != 2 || len(s.Ports) != 1 || s.Ports[0] != (composePort{Target: 3000, Published: "0", Protocol: "tcp"}) {
			return errors.New("web service must publish only one ephemeral wildcard TCP port")
		}
	}
	return nil
}

func stageRuntimeInputs(ctx context.Context, snapshot sourceIdentity, dir string, b buildArtifacts) error {
	source := snapshot.Worktree
	for _, d := range []string{"providers", "gates", "git", "pause"} {
		if err := os.Mkdir(filepath.Join(dir, d), 0o755); err != nil {
			return err
		}
	}
	for _, name := range []string{"profiles.yaml", "merge.yaml"} {
		path, err := regularSourceFile(source, filepath.Join("service/submitqueue/demo/provider/git", name))
		if err != nil {
			return err
		}
		if err := stageLabQueueConfig(path, filepath.Join(dir, "providers", name)); err != nil {
			return fmt.Errorf("stage %s for the sandbox queue: %w", name, err)
		}
	}
	if err := stageLabSchemas(ctx, snapshot, dir); err != nil {
		return err
	}
	for _, server := range serverTargets {
		path, err := regularSourceFile(source, server.dockerfile)
		if err != nil {
			return err
		}
		buildDir := filepath.Join(dir, "build", server.service)
		if err := stageFile(path, filepath.Join(buildDir, server.dockerfile)); err != nil {
			return err
		}
		if _, err := stageArtifact(b.servers[server.service], filepath.Join(buildDir, ".docker-bin", server.binary), 0o444); err != nil {
			return err
		}
	}
	return stageLabQueue(source, dir)
}

func stageLabSchemas(ctx context.Context, snapshot sourceIdentity, dir string) error {
	groups := []struct {
		service     string
		directories []string
	}{
		{"mysql-app", []string{"platform/extension/counter/mysql/schema", "submitqueue/gateway/extension/storage/mysql/schema", "submitqueue/orchestrator/extension/storage/mysql/schema"}},
		{"mysql-queue", []string{"platform/extension/messagequeue/mysql/schema"}},
	}
	var directories []string
	for _, group := range groups {
		directories = append(directories, group.directories...)
	}
	source := snapshot.Worktree
	files, err := sourceFileInventory(ctx, source, snapshot.Dirty, directories...)
	if err != nil {
		return err
	}
	if err := privateDirectory(dir); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := root.Mkdir("schema", 0o700); err != nil {
		return err
	}
	for _, group := range groups {
		schemaDir := filepath.Join("schema", group.service)
		if err := root.Mkdir(schemaDir, 0o700); err != nil {
			return err
		}
		mount, err := root.OpenFile(schemaDir, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
		if err != nil {
			return err
		}
		// MySQL drops privileges before reading this mount. The host generation remains private.
		if err := errors.Join(mount.Chmod(0o755), mount.Close()); err != nil {
			return err
		}
		for i, d := range group.directories {
			count := 0
			for _, file := range files {
				if filepath.Dir(file) != d || filepath.Ext(file) != ".sql" {
					continue
				}
				if _, err := os.Lstat(filepath.Join(source, file)); snapshot.Dirty && errors.Is(err, os.ErrNotExist) {
					continue
				}
				path, err := regularSourceFile(source, file)
				if err != nil {
					return err
				}
				if err := stageMySQLInitFile(root, path, filepath.Join(schemaDir, fmt.Sprintf("%02d-%s", i, filepath.Base(file)))); err != nil {
					return err
				}
				count++
			}
			if count == 0 {
				return fmt.Errorf("selected checkout lacks schema directory %s", d)
			}
		}
	}
	return nil
}

func stageMySQLInitFile(root *os.Root, source, destination string) (retErr error) {
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := root.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, out.Close()) }()
	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	return out.Chmod(0o644)
}

func stageLabQueue(source, dir string) error {
	const queueFile = "service/submitqueue/gateway/server/queues.yaml"
	path, err := regularSourceFile(source, queueFile)
	if err != nil {
		return err
	}
	return stageLabQueueConfig(path, filepath.Join(dir, "build", "gateway-service", queueFile))
}

func stageLabQueueConfig(source, destination string) error {
	data, err := os.ReadFile(source)
	if err != nil {
		return err
	}
	config, err := selectLabQueue(data)
	if err != nil {
		return err
	}
	return os.WriteFile(destination, config, 0o644)
}

func selectLabQueue(data []byte) ([]byte, error) {
	var config yaml.Node
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, err
	}
	if len(config.Content) != 1 || config.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("sandbox queue configuration must be a mapping")
	}
	var queues *yaml.Node
	mapping := config.Content[0].Content
	for i := 0; i < len(mapping); i += 2 {
		if mapping[i].Value != "queues" {
			continue
		}
		if queues != nil || mapping[i+1].Kind != yaml.SequenceNode {
			return nil, errors.New("sandbox queue configuration must declare one queues list")
		}
		queues = mapping[i+1]
	}
	var selected *yaml.Node
	if queues != nil {
		for _, queue := range queues.Content {
			var identity struct {
				Name string `yaml:"name"`
			}
			if err := queue.Decode(&identity); err != nil {
				return nil, err
			}
			if identity.Name == labQueue {
				if selected != nil {
					return nil, errors.New("selected checkout declares the sandbox queue more than once")
				}
				selected = queue
			}
		}
	}
	if selected == nil {
		return nil, errors.New("selected checkout does not declare the sandbox queue")
	}
	queues.Content = []*yaml.Node{selected}
	return yaml.Marshal(&config)
}

func provisionSandbox(ctx context.Context, dir, sandbox string) (string, error) {
	git, err := pinnedGit()
	if err != nil {
		return "", err
	}
	env := append(inheritedEnv("TMPDIR"), "PATH="+filepath.Dir(git))
	if _, err := captureCommand(ctx, sandbox, dir, env, nil, "-git", git, "-sandbox-dir", filepath.Join(dir, "git")); err != nil {
		return "", err
	}
	base, err := gitOutput(ctx, filepath.Join(dir, "git", "sandbox.git"), "rev-parse", "--verify", "refs/heads/main^{commit}")
	return strings.TrimSpace(string(base)), err
}

// labImageArchive binds a staged archive digest to a generation-owned image role.
type labImageArchive struct {
	service string
	path    string
	digest  string
}

func stageLabImageArchive(source, destination, service string) (labImageArchive, error) {
	digest, err := stageArtifact(source, destination, 0o400)
	return labImageArchive{service: service, path: destination, digest: digest}, err
}

func stageImages(ctx context.Context, d dockerClient, dir string, m *manifest, archives ...labImageArchive) error {
	for _, server := range serverTargets {
		tag := labImage(m.ID, server.service)
		buildDir := filepath.Join(dir, "build", server.service)
		if _, err := d.output(ctx, dir, nil, nil, "build", "--quiet", "--label", generationLabel+"="+m.Generation, "-t", tag, "-f", filepath.Join(buildDir, server.dockerfile), buildDir); err != nil {
			return fmt.Errorf("stage %s image: %w", server.service, err)
		}
		id, err := d.imageID(ctx, tag)
		if err != nil || id == "" {
			return errors.Join(err, fmt.Errorf("staged image for %s has no verifiable ID", server.service))
		}
		m.Images[server.service] = id
		if err := writeManifest(dir, *m); err != nil {
			return err
		}
	}
	for _, archive := range archives {
		if err := loadLabImageArchive(ctx, d, dir, m, archive); err != nil {
			return fmt.Errorf("stage %s image: %w", archive.service, err)
		}
	}
	return nil
}

func loadLabImageArchive(ctx context.Context, d dockerClient, dir string, m *manifest, archive labImageArchive) error {
	f, err := os.Open(archive.path)
	if err != nil {
		return err
	}
	defer f.Close()
	if digest, err := hashArtifact(archive.path); err != nil || digest != archive.digest {
		return errors.Join(err, errors.New("staged image archive digest no longer matches the selected build"))
	}
	tag := labImage(m.ID, archive.service)
	meta, err := readDockerArchiveManifest(f, tag)
	if err != nil {
		return err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	configID, err := dockerArchiveConfigID(f, meta)
	if err != nil {
		return err
	}
	m.Images[archive.service] = configID
	if err := writeManifest(dir, *m); err != nil {
		return err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	r, w := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := writeTaggedDockerArchive(f, w, meta)
		_ = w.CloseWithError(err)
		done <- err
	}()
	_, loadErr := d.output(ctx, dir, nil, r, "image", "load", "--quiet")
	_ = r.Close()
	if err := errors.Join(loadErr, <-done); err != nil {
		return err
	}
	got, err := d.imageID(ctx, tag)
	if err != nil {
		return err
	}
	if got != configID {
		return errors.New("loaded image does not match the selected Bazel artifact")
	}
	return nil
}

func privateBridgePolicy(options map[string]string) bool {
	return options[bridgeIPv4Mode] == "nat" && options[bridgeInhibitIPv4] == "true" && options[bridgeTrustedInterfaces] == ""
}

func webBridgePolicy(options map[string]string) bool {
	return options[bridgeIPv4Mode] == "nat" && options[bridgeHostBind] == "0.0.0.0" && options[bridgeTrustedInterfaces] == ""
}

func verifyLiveNetworks(r ownedResources, m manifest) error {
	if len(r.networks) != 2 {
		return errors.New("lab container or network set is incomplete")
	}
	privateName, edgeName := m.ID+"_"+privateNetwork, m.ID+"_"+edgeNetwork
	for _, n := range r.networks {
		if n.Driver != "bridge" || n.EnableIPv6 || n.Options[bridgeTrustedInterfaces] != "" {
			return errors.New("unexpected lab network driver or addressing")
		}
		switch n.Name {
		case privateName:
			if !n.Internal || !privateBridgePolicy(n.Options) {
				return errors.New("lab processing network is not isolated")
			}
		case edgeName:
			if n.Internal || !webBridgePolicy(n.Options) {
				return errors.New("lab UI edge does not match the expected wildcard NAT bridge")
			}
		default:
			return errors.New("unexpected network on lab project")
		}
	}
	return nil
}

func verifyLabContainerPorts(r ownedResources, m manifest, ready bool) ([]string, error) {
	if len(r.containers) != len(labServices) {
		return nil, errors.New("lab container set is incomplete")
	}
	var urls []string
	privateName, edgeName := m.ID+"_"+privateNetwork, m.ID+"_"+edgeNetwork
	serviceSeen := make(map[string]bool)
	for _, c := range r.containers {
		name := c.Config.Labels[serviceLabel]
		if serviceSeen[name] || !slices.Contains(labServices, name) || (ready && !c.State.Running) {
			return nil, errors.New("unexpected or inactive lab service")
		}
		serviceSeen[name] = true
		imageService := name
		if name == "mysql-app" || name == "mysql-queue" {
			imageService = mysqlImage
		}
		if image, ok := m.Images[imageService]; ok && image != c.Image {
			return nil, fmt.Errorf("%s does not use the selected build artifact", name)
		}
		if _, ok := c.NetworkSettings.Networks[privateName]; !ok || c.HostConfig.PublishAllPorts {
			return nil, errors.New("lab service is outside its private network or publishes all ports")
		}
		if name != webService {
			if len(c.NetworkSettings.Networks) != 1 || len(c.HostConfig.PortBindings) != 0 {
				return nil, fmt.Errorf("%s has an unexpected network or published port", name)
			}
			for _, binds := range c.NetworkSettings.Ports {
				if len(binds) != 0 {
					return nil, errors.New("unexpected service port publication")
				}
			}
			continue
		}
		if _, ok := c.NetworkSettings.Networks[edgeName]; !ok || len(c.NetworkSettings.Networks) != 2 {
			return nil, errors.New("web is not on its expected networks")
		}
		planned := c.HostConfig.PortBindings["3000/tcp"]
		if len(c.HostConfig.PortBindings) != 1 || len(planned) != 1 || planned[0].HostIP != "" || (planned[0].HostPort != "" && planned[0].HostPort != "0") {
			return nil, errors.New("unexpected configured web port publication")
		}
		if !ready {
			if c.State.Running {
				return nil, errors.New("web is already running before lab publication")
			}
			continue
		}
		if len(c.NetworkSettings.Ports) != 1 {
			return nil, errors.New("unexpected live web port publication")
		}
		var err error
		urls, err = wildcardBrowserURLs(c.NetworkSettings.Ports["3000/tcp"])
		if err != nil {
			return nil, err
		}
	}
	return urls, nil
}

func wildcardBrowserURLs(binds []dockerPort) ([]string, error) {
	var ipv4, ipv6 string
	for _, bind := range binds {
		port, err := strconv.ParseUint(bind.HostPort, 10, 16)
		if err != nil || port == 0 {
			return nil, errors.New("web has no valid assigned port")
		}
		switch {
		case bind.HostIP == "0.0.0.0" && ipv4 == "":
			ipv4 = bind.HostPort
		case bind.HostIP == "::" && ipv6 == "":
			ipv6 = bind.HostPort
		default:
			return nil, errors.New("web listener is not a unique wildcard mapping")
		}
	}
	if ipv4 == "" || (ipv6 != "" && ipv6 != ipv4) {
		return nil, errors.New("web requires IPv4 wildcard and the same assigned port on IPv6 when mapped")
	}
	urls := []string{"http://" + net.JoinHostPort("127.0.0.1", ipv4)}
	if ipv6 != "" {
		urls = append(urls, "http://"+net.JoinHostPort("::1", ipv6))
	}
	return urls, nil
}
