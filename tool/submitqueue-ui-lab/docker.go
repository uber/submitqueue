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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"github.com/bazelbuild/rules_go/go/runfiles"
)

const (
	projectLabel    = "com.docker.compose.project"
	generationLabel = "submitqueue.ui-lab.generation"
	serviceLabel    = "com.docker.compose.service"
)

type dockerIdentity struct {
	Socket  string          `json:"socket,omitempty"`
	TLSHost string          `json:"tls_host,omitempty"`
	ID      string          `json:"id"`
	Peer    processIdentity `json:"peer"`
}

type dockerClient struct {
	executable string
	configDir  string
	tlsDir     string
	identity   dockerIdentity
	rootless   bool
	ownerLease *os.File
}

func localDockerSocket(ctx context.Context, executable string) (string, int, error) {
	host := os.Getenv("DOCKER_HOST")
	if envContext := os.Getenv("DOCKER_CONTEXT"); envContext != "" || host == "" {
		if envContext != "" && host != "" {
			return "", 0, errors.New("set only one of DOCKER_CONTEXT and DOCKER_HOST")
		}
		args := []string{"context", "inspect", "--format", "{{(index .Endpoints \"docker\").Host}}"}
		if envContext != "" {
			args = append(args, envContext)
		}
		output, err := captureCommand(ctx, executable, "", inheritedEnv("PATH", "HOME", "DOCKER_CONFIG", "XDG_CONFIG_HOME"), nil, args...)
		if err != nil {
			return "", 0, fmt.Errorf("resolve selected Docker context: %w", err)
		}
		host = strings.TrimSpace(string(output))
	}
	path, local := strings.CutPrefix(host, "unix://")
	if !local || !filepath.IsAbs(path) {
		return "", 0, errors.New("Docker context must resolve to a direct local Unix socket; TLS loopback brokers require explicit DOCKER_HOST")
	}
	path, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", 0, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", 0, err
	}
	if info.Mode()&os.ModeSocket == 0 {
		return "", 0, errors.New("selected Docker endpoint is not a Unix socket")
	}
	pid, err := localDockerPeer(ctx, path)
	if err != nil {
		return "", 0, err
	}
	return path, pid, nil
}

func newDockerClient(ctx context.Context, dir string, requirePublishing bool) (dockerClient, error) {
	var d dockerClient
	if runtime.GOOS != "linux" {
		return d, errors.New("Submitqueue UI Lab requires Linux to verify local process ownership and Docker networking")
	}
	exe, err := exec.LookPath("docker")
	if err != nil {
		return d, err
	}
	d.executable = exe
	var pid int
	if host := os.Getenv("DOCKER_HOST"); strings.HasPrefix(host, "tcp:") {
		if os.Getenv("DOCKER_CONTEXT") != "" || os.Getenv("DOCKER_TLS_VERIFY") != "1" {
			return d, errors.New("loopback TCP Docker requires explicit TLS verification and no Docker context")
		}
		if err := verifyLoopbackDockerEndpoint(ctx, host); err != nil {
			return d, err
		}
		certDir := os.Getenv("DOCKER_CERT_PATH")
		if err := verifyDockerTLSFiles(certDir); err != nil {
			return d, err
		}
		d.identity.TLSHost, d.tlsDir = host, certDir
	} else {
		socket, peerPID, err := localDockerSocket(ctx, exe)
		if err != nil {
			return d, err
		}
		pid, d.identity.Socket = peerPID, socket
		d.identity.Peer, err = identifyProcess(pid)
		if err != nil {
			return d, errors.New("cannot verify the direct Docker daemon process identity")
		}
	}
	d.configDir = filepath.Join(dir, "docker-cli")
	if err := verifyDockerCLIConfig(d.configDir); err != nil {
		return d, err
	}
	out, err := d.output(ctx, "", nil, nil, "info", "--format", "{{json .}}")
	if err != nil {
		return d, fmt.Errorf("query local Docker daemon: %w", err)
	}
	var info struct {
		ID, ServerVersion, OSType string
		SecurityOptions           []string
	}
	if err := json.Unmarshal(out, &info); err != nil {
		return d, err
	}
	if info.ID == "" || info.OSType != "linux" {
		return d, errors.New("unsupported or unidentified Docker daemon")
	}
	d.identity.ID = info.ID
	for _, opt := range info.SecurityOptions {
		d.rootless = d.rootless || opt == "name=rootless"
	}
	if d.identity.TLSHost != "" && !d.rootless {
		return d, errors.New("loopback TLS Docker requires a trusted rootless daemon")
	}
	if requirePublishing {
		if pid != 0 {
			if err := verifyDockerRoutingPolicy(pid, info.ServerVersion); err != nil {
				return d, err
			}
		}

	}
	if pid != 0 {
		freshPID, err := localDockerPeer(ctx, d.identity.Socket)
		if err != nil {
			return d, err
		}
		freshPeer, err := identifyProcess(freshPID)
		if err != nil || freshPeer != d.identity.Peer {
			return d, errors.New("Docker daemon changed during local verification")
		}
	}

	return d, nil
}

func (d dockerClient) verifyComposeStartup(ctx context.Context) error {
	help, err := d.composeOutput(ctx, "", nil, "up", "--help")
	if err != nil {
		return err
	}
	if !supportsComposeWait(help) {
		return errors.New("the pinned Compose tool must support up --wait and --wait-timeout")
	}
	return nil
}

func supportsComposeWait(help []byte) bool {
	flags := strings.Fields(string(help))
	return slices.Contains(flags, "--wait") && slices.Contains(flags, "--wait-timeout")
}

func (d dockerClient) recheckPublicationDaemon(ctx context.Context, dir string) (dockerClient, error) {
	ctx, cancel := context.WithTimeout(ctx, probeLimit)
	defer cancel()
	fresh, err := newDockerClient(ctx, dir, true)
	if err != nil {
		return dockerClient{}, err
	}
	if fresh.identity != d.identity {
		return dockerClient{}, errors.New("verified Docker daemon changed during lab startup")
	}
	fresh.ownerLease = d.ownerLease
	return fresh, nil
}

func verifyLoopbackDockerEndpoint(ctx context.Context, endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "tcp" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return errors.New("invalid loopback TCP Docker endpoint")
	}
	port, portErr := strconv.ParseUint(u.Port(), 10, 16)
	if portErr != nil || port == 0 {
		return errors.New("loopback TCP Docker requires an explicit port")
	}
	host := u.Hostname()
	if host == "localhost" {
		ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if err == nil && len(ips) != 0 {
			for _, ip := range ips {
				if !ip.Unmap().IsLoopback() {
					return errors.New("Docker localhost must resolve only to loopback")
				}
			}
			return nil
		}
	} else if ip, err := netip.ParseAddr(host); err == nil && ip.Zone() == "" && ip.Unmap().IsLoopback() {
		return nil
	}
	return errors.New("Docker TCP endpoint must be explicitly loopback")
}

func verifyDockerTLSFiles(dir string) error {
	if !filepath.IsAbs(dir) {
		return errors.New("loopback TLS Docker requires an absolute DOCKER_CERT_PATH")
	}
	for _, name := range []string{"ca.pem", "cert.pem", "key.pem"} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil || !info.Mode().IsRegular() {
			return errors.New("loopback TLS Docker CA, client certificate and key must be existing regular files")
		}
	}
	return nil
}

func verifyDockerCLIConfig(dir string) error {
	if err := privateDirectory(dir); err != nil {
		return err
	}
	path := filepath.Join(dir, "config.json")
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > 64 {
		return errors.New("lab Docker client config is not empty")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(bytes.TrimSpace(b), []byte("{}")) {
		return errors.New("lab Docker client config must not contain proxies or credentials")
	}
	return nil
}

func verifyDockerRoutingPolicy(pid int, version string) error {
	major, err := directDockerMajor(version)
	if err != nil {
		return err
	}
	f, err := os.Open(filepath.Join("/proc", strconv.Itoa(pid), "cmdline"))
	if err != nil {
		return errors.New("cannot read local dockerd startup policy")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil || len(data) == 65537 || !safeDockerRoutingFlags(strings.Split(string(data), "\x00"), major) {
		flags := "--allow-direct-routing=false and --iptables=true"
		if major >= 29 {
			flags += " and --firewall-backend=iptables"
		}
		return fmt.Errorf("direct dockerd must have explicit startup flags %s", flags)
	}
	return nil
}

func directDockerMajor(version string) (int, error) {
	majorText, rest, dotted := strings.Cut(version, ".")
	major, err := strconv.Atoi(majorText)
	if err != nil || !dotted || rest == "" || strconv.Itoa(major) != majorText || major < 28 {
		return 0, errors.New("direct Unix Docker requires Engine 28 or newer to verify safe routing flags")
	}
	return major, nil
}

func safeDockerRoutingFlags(args []string, major int) bool {
	if len(args) == 0 || filepath.Base(args[0]) != "dockerd" {
		return false
	}
	required := map[string]string{"--allow-direct-routing": "false", "--iptables": "true"}
	if major >= 29 {
		required["--firewall-backend"] = "iptables"
	}
	seen := make(map[string]bool)
	for _, arg := range args[1:] {
		key, value, _ := strings.Cut(arg, "=")
		if key == "--firewall-backend" && value != "iptables" {
			return false
		}
		if expected, relevant := required[key]; relevant {
			if value != expected || seen[key] {
				return false
			}
			seen[key] = true
		}
	}
	return len(seen) == len(required)
}

func (d dockerClient) endpoint() string {
	if d.identity.TLSHost != "" {
		return d.identity.TLSHost
	}
	return "unix://" + d.identity.Socket
}

func (d dockerClient) privateConfigEnv() []string {
	clean := append(inheritedEnv("PATH"), "HOME="+d.configDir, "XDG_CONFIG_HOME="+d.configDir, "DOCKER_CONFIG="+d.configDir)
	if d.identity.TLSHost != "" {
		clean = append(clean, "DOCKER_TLS_VERIFY=1", "DOCKER_CERT_PATH="+d.tlsDir)
	}
	return clean
}

func (d dockerClient) output(ctx context.Context, dir string, env []string, input io.Reader, args ...string) ([]byte, error) {
	base := []string{"--config", d.configDir, "--host", d.endpoint()}
	if d.identity.TLSHost != "" {
		if err := verifyLoopbackDockerEndpoint(ctx, d.identity.TLSHost); err != nil {
			return nil, err
		}
		base = append(base, "--tlsverify")
	}
	return captureLeasedCommand(ctx, d.executable, dir, append(d.privateConfigEnv(), env...), input, d.ownerLease, append(base, args...)...)
}

func (d dockerClient) composeOutput(ctx context.Context, dir string, env []string, args ...string) ([]byte, error) {
	if d.identity.TLSHost != "" {
		if err := verifyLoopbackDockerEndpoint(ctx, d.identity.TLSHost); err != nil {
			return nil, err
		}
	}
	executable, err := runfiles.Rlocation("rules_docker_compose/docker_compose/current_docker_compose_toolchain/docker-compose")
	if err != nil {
		return nil, fmt.Errorf("locate pinned Compose in the lab CLI's Bazel runfiles: %w", err)
	}
	clean := append(d.privateConfigEnv(), "DOCKER_HOST="+d.endpoint())
	return captureLeasedCommand(ctx, executable, dir, append(clean, env...), nil, d.ownerLease, args...)
}

func (d dockerClient) compose(ctx context.Context, dir, id string, args ...string) ([]byte, error) {
	prefix := []string{"--env-file", os.DevNull, "--project-name", id, "-f", filepath.Join(dir, "compose.json")}
	return d.composeOutput(ctx, dir, nil, append(prefix, args...)...)
}

func labImage(id, service string) string { return id + "-" + service + ":latest" }

type ownedResources struct {
	containers []dockerContainer
	networks   []dockerNetwork
	volumes    []dockerVolume
}

type dockerContainer struct {
	ID         string
	Image      string
	State      struct{ Running bool }
	Config     struct{ Labels map[string]string }
	HostConfig struct {
		PortBindings    map[string][]dockerPort
		PublishAllPorts bool
	}
	NetworkSettings struct {
		Networks map[string]json.RawMessage
		Ports    map[string][]dockerPort
	}
}

type dockerPort struct{ HostIP, HostPort string }

type dockerNetwork struct {
	ID, Name, Driver     string
	Internal, EnableIPv6 bool
	Labels, Options      map[string]string
}

type dockerVolume struct {
	Name   string
	Labels map[string]string
}

func inspectResources[T any](ctx context.Context, d dockerClient, id, kind string, list ...string) ([]T, error) {
	args := append(list, "--filter", "label="+projectLabel+"="+id, "--quiet")
	out, err := d.output(ctx, "", nil, nil, args...)
	if err != nil {
		return nil, err
	}
	keys := strings.Fields(string(out))
	if len(keys) == 0 {
		return nil, nil
	}
	if len(keys) > 16 {
		return nil, errors.New("unexpected number of resources carrying lab project identity")
	}
	for _, key := range keys {
		if strings.HasPrefix(key, "-") {
			return nil, errors.New("invalid resource identity")
		}
	}
	out, err = d.output(ctx, "", nil, nil, append([]string{kind, "inspect", "--"}, keys...)...)
	if err != nil {
		return nil, err
	}
	var resources []T
	if err := json.Unmarshal(out, &resources); err != nil {
		return nil, err
	}
	return resources, nil
}

func (d dockerClient) ownedResources(ctx context.Context, m manifest) (ownedResources, error) {
	var r ownedResources
	if d.identity != m.Docker {
		return r, errors.New("selected Docker daemon does not match the recorded lab daemon")
	}
	matches := func(labels map[string]string) bool {
		return labels[projectLabel] == m.ID && labels[generationLabel] == m.Generation
	}
	containers, err := inspectResources[dockerContainer](ctx, d, m.ID, "container", "container", "ls", "--all")
	if err != nil {
		return r, err
	}
	networks, err := inspectResources[dockerNetwork](ctx, d, m.ID, "network", "network", "ls")
	if err != nil {
		return r, err
	}
	volumes, err := inspectResources[dockerVolume](ctx, d, m.ID, "volume", "volume", "ls")
	if err != nil {
		return r, err
	}
	for _, c := range containers {
		if !matches(c.Config.Labels) {
			return r, errors.New("container ownership labels do not match")
		}
	}
	for _, n := range networks {
		if !matches(n.Labels) {
			return r, errors.New("network ownership labels do not match")
		}
	}
	for _, v := range volumes {
		if !matches(v.Labels) {
			return r, errors.New("volume ownership labels do not match")
		}
	}
	return ownedResources{containers: containers, networks: networks, volumes: volumes}, nil
}

func (d dockerClient) imageID(ctx context.Context, tag string) (string, error) {
	out, err := d.output(ctx, "", nil, nil, "image", "ls", "--no-trunc", "--quiet", "--filter", "reference="+tag)
	if err != nil {
		return "", err
	}
	ids := strings.Fields(string(out))
	if len(ids) == 0 {
		return "", nil
	}
	if len(ids) != 1 || !strings.HasPrefix(ids[0], "sha256:") {
		return "", errors.New("unexpected image identity")
	}
	return ids[0], nil
}

func (d dockerClient) removeLabResources(ctx context.Context, m manifest) error {
	r, err := d.ownedResources(ctx, m)
	if err != nil {
		return err
	}
	var result error
	for _, c := range r.containers {
		if c.State.Running {
			_, err := d.output(ctx, "", nil, nil, "container", "stop", "--time", "5", "--", c.ID)
			result = errors.Join(result, err)
		}
		_, err := d.output(ctx, "", nil, nil, "container", "rm", "--", c.ID)
		result = errors.Join(result, err)
	}
	for _, n := range r.networks {
		_, err := d.output(ctx, "", nil, nil, "network", "rm", "--", n.ID)
		result = errors.Join(result, err)
	}
	for _, v := range r.volumes {
		_, err := d.output(ctx, "", nil, nil, "volume", "rm", "--", v.Name)
		result = errors.Join(result, err)
	}
	for _, service := range []string{"gateway-service", "orchestrator-service", "runway-service", webService, mysqlImage} {
		tag := labImage(m.ID, service)
		id, err := d.imageID(ctx, tag)
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		if id == "" {
			continue
		}
		if id != m.Images[service] {
			if m.Images[service] != "" || (service == webService || service == mysqlImage) || !d.hasImageGeneration(ctx, id, m.Generation) {
				result = errors.Join(result, fmt.Errorf("image %s has no matching recorded identity; refusing removal", tag))
				continue
			}
		}
		_, err = d.output(ctx, "", nil, nil, "image", "rm", "--", tag)
		result = errors.Join(result, err)
	}
	if result == nil {
		remaining, err := d.ownedResources(ctx, m)
		if err != nil {
			return err
		}
		if len(remaining.containers)+len(remaining.networks)+len(remaining.volumes) != 0 {
			return errors.New("lab resources remain after verified removal attempt")
		}
	}

	return result
}

func (d dockerClient) hasImageGeneration(ctx context.Context, id, generation string) bool {
	out, err := d.output(ctx, "", nil, nil, "image", "inspect", "--format", "{{index .Config.Labels \""+generationLabel+"\"}}", "--", id)
	return err == nil && strings.TrimSpace(string(out)) == generation
}
