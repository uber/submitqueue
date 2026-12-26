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
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/user"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/term"
)

const (
	startupLimit = 45 * time.Minute
	probeLimit   = 8 * time.Second
	drainLimit   = 18 * time.Second
	stopLimit    = 75 * time.Second
)

func runCommand(ctx context.Context, opts commandOptions, out, diagnostic io.Writer) error {
	if opts.name == "resolve-worktree" {
		root, err := resolveLabWorktree(ctx, opts.worktree)
		if err != nil {
			return err
		}
		if opts.json {
			return emitJSON(out, "ok", map[string]string{"worktree": root}, nil)
		}
		_, err = fmt.Fprintln(out, root)
		return err
	}
	root, err := stateRoot()
	if err != nil {
		return err
	}
	if opts.name == "start" {
		return startLab(ctx, root, opts, out, diagnostic)
	}
	if err := privateDirectory(root); err != nil {
		if opts.name == "sessions" && errors.Is(err, os.ErrNotExist) {
			return showLabs(out, opts.json, []labView{})
		}
		return err
	}
	if opts.name == "sessions" {
		return listLabs(ctx, root, opts.json, out)
	}
	dir := filepath.Join(root, opts.id)
	m, err := readManifest(dir)
	if err != nil {
		return err
	}
	if isTrafficCommand(opts.name) {
		return runTrafficCommand(ctx, os.Stdin, out, dir, opts, m)
	}
	switch opts.name {
	case "inspect":
		return showLab(out, opts.json, inspectLab(ctx, dir, m))
	case "credentials":
		return printCredentials(ctx, out, dir, m)
	case "cleanup":
		if err := cleanupStaleLab(ctx, dir, m); err != nil {
			return err
		}
		fresh, err := readManifest(dir)
		if err != nil {
			return err
		}
		return showLab(out, opts.json, publicView(fresh))
	default:
		return errors.New("invalid command")
	}
}

func showLab(out io.Writer, jsonOutput bool, view labView) error {
	if jsonOutput {
		return emitJSON(out, view.State, view, nil)
	}
	_, err := fmt.Fprintf(out, "%s\t%s\t%s\t%s\n", view.ID, view.State, view.Source.Head, view.BrowserURL)
	return err
}

func showLabs(out io.Writer, jsonOutput bool, views []labView) error {
	if jsonOutput {
		return emitJSON(out, "ok", views, nil)
	}
	for _, view := range views {
		if err := showLab(out, false, view); err != nil {
			return err
		}
	}
	return nil
}

func listLabs(ctx context.Context, root string, asJSON bool, out io.Writer) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	views := []labView{}
	for _, entry := range entries {
		if !entry.IsDir() || !validSessionID(entry.Name()) {
			continue
		}
		dir := filepath.Join(root, entry.Name())
		m, err := readManifest(dir)
		if err != nil {
			views = append(views, labView{ID: entry.Name(), State: stateUnavailable, Diagnostic: "cannot verify manifest"})
			continue
		}
		views = append(views, inspectLab(ctx, dir, m))
	}
	return showLabs(out, asJSON, views)
}

func publicView(m manifest) labView {
	view := m.labView
	view.ImageDigests = m.Images
	view.Actionable = false
	view.BrowserURL = ""
	return view
}

func inspectLab(ctx context.Context, dir string, m manifest) labView {
	view := publicView(m)
	if m.State == stateStopped || m.State == stateUnavailable {
		return view
	}
	live, err := ownerIsLive(dir, m)
	if err != nil || !live {
		view.State, view.Diagnostic = stateUnavailable, "cannot verify a live session owner"
		return view
	}
	if m.State != stateReady {
		return view
	}
	ctx, cancel := context.WithTimeout(ctx, probeLimit)
	defer cancel()
	if err := verifyLiveLab(ctx, dir, m); err != nil {
		view.State, view.Diagnostic = stateUnavailable, err.Error()
		return view
	}
	view.Actionable, view.BrowserURL = true, m.BrowserURL
	if slices.Contains(m.Capabilities, scopedTraffic) {
		if tip, err := gitOutput(ctx, sandboxRepo(dir), "rev-parse", "--verify", "refs/heads/main^{commit}"); err == nil {
			view.SandboxTip = strings.TrimSpace(string(tip))
		}
	}
	return view
}

func verifyLabResources(ctx context.Context, dir string, m manifest) (dockerClient, ownedResources, error) {
	d, err := newDockerClient(ctx, dir, true)
	if err != nil {
		return d, ownedResources{}, err
	}
	r, err := d.ownedResources(ctx, m)
	if err != nil {
		return d, ownedResources{}, err
	}
	if err := verifyLiveNetworks(r, m); err != nil {
		return d, ownedResources{}, err
	}
	urls, err := verifyLabContainerPorts(r, m, true)
	if err != nil {
		return d, ownedResources{}, err
	}
	if urls[0] != m.BrowserURL {
		return d, ownedResources{}, errors.New("live UI endpoint does not match this generation")
	}
	return d, r, nil
}

func verifyLiveLab(ctx context.Context, dir string, m manifest) error {
	if _, _, err := verifyLabResources(ctx, dir, m); err != nil {
		return err
	}
	return confirmReadyGeneration(dir, m)
}

func confirmReadyGeneration(dir string, m manifest) error {
	fresh, err := readManifest(dir)
	if err != nil || fresh.Generation != m.Generation || fresh.State != stateReady || fresh.Owner != m.Owner {
		return errors.New("lab is no longer ready")
	}
	live, err := ownerIsLive(dir, fresh)
	if err != nil || !live {
		return errors.New("lab owner is no longer verifiable")
	}
	return nil
}

func printCredentials(ctx context.Context, out io.Writer, dir string, m manifest) error {
	f, ok := out.(*os.File)
	if !ok {
		return errors.New("credentials must be read in the owning user's terminal")
	}
	if !term.IsTerminal(int(f.Fd())) {
		return errors.New("credentials will not be written outside a local terminal")
	}
	if !inspectLab(ctx, dir, m).Actionable {
		return errors.New("credentials are available only for a verified ready lab")
	}
	secret, err := os.ReadFile(filepath.Join(dir, "password"))
	if err != nil {
		return err
	}
	return writeBrowserCredentials(out, string(secret))
}

func writeBrowserCredentials(out io.Writer, password string) error {
	_, err := fmt.Fprintf(out, "Username: test\nPassword: %s\n", password)
	return err
}

func readLabPassword(ctx context.Context, prompt bool) (string, error) {
	if !prompt {
		return randomHex(32), nil
	}
	tty, err := openLabTerminal()
	if err != nil {
		return "", errors.New("--prompt-password requires a controlling terminal")
	}
	defer tty.Close()
	password, err := readHiddenLabPassword(ctx, int(tty.Fd()))
	_, _ = fmt.Fprintln(tty)
	return password, err
}

func openLabTerminal() (*os.File, error) {
	tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	if !term.IsTerminal(int(tty.Fd())) {
		_ = tty.Close()
		return nil, errors.New("controlling terminal unavailable")
	}
	return tty, nil
}

const maxLabPasswordBytes = 256

func validateLabPassword(input []byte) (string, error) {
	password := string(input)
	if len(input) > maxLabPasswordBytes || !utf8.Valid(input) || strings.TrimSpace(password) == "" || strings.ContainsRune(password, '$') || strings.ContainsFunc(password, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return "", errors.New("browser password must contain 1–256 bytes of printable text, must not be all whitespace, and cannot contain $")
	}
	return password, nil
}

func writeLabReady(out io.Writer, m manifest, jsonOutput bool, forward string) error {
	if jsonOutput {
		view := publicView(m)
		view.BrowserURL, view.Actionable = m.BrowserURL, true
		return emitJSON(out, stateReady, struct {
			labView
			SSHForward string `json:"ssh_forward,omitempty"`
		}{view, forward}, nil)
	}
	_, err := fmt.Fprintf(out, "Ready %s %s\n", m.ID, m.BrowserURL)
	return err
}

func printLabTerminalDetails(diagnostic io.Writer, jsonOutput bool, password, forward string) {
	if jsonOutput {
		return
	}
	tty, err := openLabTerminal()
	if err != nil {
		return
	}
	defer tty.Close()
	if err := writeBrowserCredentials(tty, password); err != nil {
		_, _ = fmt.Fprintln(diagnostic, "could not print browser login in the terminal; use the credentials command")
		return
	}
	if forward != "" {
		_, _ = fmt.Fprintf(tty, "SSH forward (run where the browser is; substitute your usual SSH destination if needed):\n%s\n", forward)
	}
}

func labSSHForward(browserURL string) string {
	connection := os.Getenv("SSH_CONNECTION")
	if connection == "" {
		return ""
	}
	host, _ := os.Hostname()
	var account string
	if u, err := user.Current(); err == nil {
		account = u.Username
	}
	return sshBrowserForward(connection, browserURL, host, account)
}

var sshHostnamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9-]*$`)
var sshAccountPattern = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$`)

func sshBrowserForward(connection, browserURL, host, account string) string {
	endpoints := strings.Fields(connection)
	if len(endpoints) != 4 || len(host) > 253 {
		return ""
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) > 63 || !sshHostnamePattern.MatchString(label) || strings.HasSuffix(label, "-") {
			return ""
		}
	}
	for _, i := range []int{0, 2} {
		if ip, err := netip.ParseAddr(endpoints[i]); err != nil || ip.IsUnspecified() || ip.IsMulticast() {
			return ""
		}
	}
	if !validSSHPort(endpoints[1]) || !validSSHPort(endpoints[3]) {
		return ""
	}
	u, err := url.Parse(browserURL)
	if err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.User != nil || u.Path != "" || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || !validSSHPort(u.Port()) {
		return ""
	}
	if sshAccountPattern.MatchString(account) {
		host = account + "@" + host
	}
	port := u.Port()
	command := "ssh -N -L 127.0.0.1:" + port + ":127.0.0.1:" + port
	if endpoints[3] != "22" {
		command += " -p " + endpoints[3]
	}
	return command + " " + host
}

func validSSHPort(value string) bool {
	port, err := strconv.ParseUint(value, 10, 16)
	return err == nil && port != 0 && strconv.FormatUint(port, 10) == value
}

func startLab(parent context.Context, root string, opts commandOptions, out, diagnostic io.Writer) (startErr error) {
	ctx, cancel := context.WithTimeout(parent, startupLimit)
	defer cancel()
	rootPath, err := canonicalWorktree(opts.worktree)
	if err != nil {
		return err
	}
	source, err := snapshotSource(ctx, rootPath, opts.includeDirty)
	if err != nil {
		return err
	}
	token, err := readLabPassword(ctx, opts.promptPassword)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err = createExternalDirectory(root, source.Worktree)
	if err != nil {
		return err
	}
	owner, err := identifyProcess(os.Getpid())
	if err != nil {
		return err
	}
	id := "lab-" + randomHex(12)
	dir := filepath.Join(root, id)
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	provisioned := false
	defer func() {
		if !provisioned {
			_ = os.RemoveAll(dir)
		}
	}()
	if err := os.Mkdir(filepath.Join(dir, "docker-cli"), 0o700); err != nil {
		return err
	}
	probe, cancelProbe := context.WithTimeout(ctx, probeLimit)
	docker, err := newDockerClient(probe, dir, true)
	if err == nil {
		err = docker.verifyComposeStartup(probe)
	}
	cancelProbe()
	if err != nil {
		return err
	}
	builder, err := newBazelBuild(source.Worktree, dir)
	if err != nil {
		return err
	}
	lock, err := lockSession(ctx, dir, "owner.lock")
	if err != nil {
		return err
	}
	defer lock.Close()
	docker.ownerLease = lock
	m := manifest{Version: protocolVersion, Owner: owner, Docker: docker.identity, Images: make(map[string]string), labView: labView{
		ID: id, Generation: randomHex(16), State: stateStarting, Source: source, Queue: labQueue,
	}}
	if err := writeManifest(dir, m); err != nil {
		return err
	}
	provisioned = true
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), stopLimit)
		defer cancel()
		stopErr := settleLabOnExit(ctx, dir, m, lock)
		if stopErr != nil {
			startErr = errors.Join(startErr, fmt.Errorf("%s incomplete shutdown: %w", id, stopErr))
		}
		if stopErr == nil {
			_, _ = fmt.Fprintf(diagnostic, "%s stopped\n", id)
		}
	}()
	_, _ = fmt.Fprintf(diagnostic, "%s building %s\n", id, source.Head)
	if err := os.WriteFile(filepath.Join(dir, "password"), []byte(token), 0o600); err != nil {
		return err
	}
	if err := prepareLab(ctx, docker, builder, dir, &m, opts.includeDirty, token, diagnostic); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.State, m.ReadyAtMs = stateReady, time.Now().UnixMilli()
	m.Capabilities = []string{"authenticated-browser", "empty-start", scopedTraffic}
	for _, name := range gateGroups {
		m.GateScopes = append(m.GateScopes, gateScope{Group: name, Tenant: labQueue, Partition: labQueue})
	}
	if err := writeManifest(dir, m); err != nil {
		return err
	}
	forward := labSSHForward(m.BrowserURL)
	if err := writeLabReady(out, m, opts.json, forward); err != nil {
		return err
	}
	printLabTerminalDetails(diagnostic, opts.json, token, forward)
	<-parent.Done()
	return nil
}

func createExternalDirectory(path, source string) (string, error) {
	if !filepath.IsAbs(path) || pathInside(path, source) {
		return "", errors.New("lab storage must be outside the selected checkout")
	}
	ancestor := filepath.Clean(path)
	for {
		resolved, err := filepath.EvalSymlinks(ancestor)
		if err == nil {
			rel, err := filepath.Rel(ancestor, path)
			if err != nil {
				return "", err
			}
			path = filepath.Join(resolved, rel)
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if _, err := os.Lstat(ancestor); !errors.Is(err, os.ErrNotExist) {
			return "", errors.New("lab storage path includes an unresolvable symlink")
		}
		ancestor = filepath.Dir(ancestor)
	}
	if pathInside(path, source) {
		return "", errors.New("lab storage resolves inside the selected checkout")
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return "", err
	}
	return path, privateDirectory(path)
}

func prepareLab(ctx context.Context, d dockerClient, builder bazelBuild, dir string, m *manifest, includeDirty bool, token string, diagnostic io.Writer) error {
	t0 := time.Now()
	log, err := os.OpenFile(filepath.Join(dir, "build.log"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	var buildOutput boundedBuffer
	b, err := builder.build(ctx, &buildOutput)
	_, _ = log.Write(buildOutput.Bytes())
	_ = log.Close()
	if err != nil {
		return fmt.Errorf("%w; see private build log for %s", err, m.ID)
	}
	_, _ = fmt.Fprintf(diagnostic, "%s build complete (%s)\n", m.ID, time.Since(t0).Round(time.Millisecond))
	if err := stageLabClient(dir); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "generation"), []byte(m.Generation), 0o444); err != nil {
		return err
	}
	if err := stageRuntimeInputs(ctx, m.Source, dir, b); err != nil {
		return err
	}
	webArchive, err := stageLabImageArchive(b.web, filepath.Join(dir, "web-image.tar"), webService)
	if err != nil {
		return err
	}
	mysqlArchive, err := stageLabImageArchive(b.mysql, filepath.Join(dir, "mysql-image.tar"), mysqlImage)
	if err != nil {
		return err
	}
	sandbox := filepath.Join(dir, "gitsandbox")
	if _, err := stageArtifact(b.sandbox, sandbox, 0o500); err != nil {
		return err
	}
	m.SandboxBase, err = provisionSandbox(ctx, dir, sandbox)
	if err != nil {
		return err
	}
	if err := verifySourceSnapshot(ctx, m.Source, includeDirty); err != nil {
		return err
	}
	selected, err := renderSourceCompose(ctx, d, m.Source.Worktree, dir, *m, token)
	if err != nil {
		return err
	}
	plan, err := labCompose(selected, dir, *m, token, d.rootless)
	if err != nil {
		return err
	}
	jsonPlan, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "compose.json"), jsonPlan, 0o600); err != nil {
		return err
	}
	data, err := d.compose(ctx, dir, m.ID, "config", "--format", "json")
	if err != nil {
		return err
	}
	var effective composeFile
	if err := json.Unmarshal(data, &effective); err != nil {
		return err
	}
	if err := verifyComposeIsolation(effective, m.Generation); err != nil {
		return err
	}
	if err := removeLabBazelOutput(dir); err != nil {
		return err
	}
	d, err = d.recheckPublicationDaemon(ctx, dir)
	if err != nil {
		return err
	}
	m.Assets, m.DaemonMutationPending = true, true
	if err := writeManifest(dir, *m); err != nil {
		return err
	}
	t0 = time.Now()
	if err := stageImages(ctx, d, dir, m, mysqlArchive, webArchive); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(diagnostic, "%s image staging complete (%s)\n", m.ID, time.Since(t0).Round(time.Millisecond))
	if _, err := d.compose(ctx, dir, m.ID, "create", "--no-build", "--pull", "never"); err != nil {
		return fmt.Errorf("create isolated lab resources without starting apps: %w", err)
	}
	created, err := d.ownedResources(ctx, *m)
	if err != nil {
		return err
	}
	if err := verifyLiveNetworks(created, *m); err != nil {
		return err
	}
	if _, err := verifyLabContainerPorts(created, *m, false); err != nil {
		return err
	}
	upArgs := []string{"up", "--detach", "--no-build", "--pull", "never", "--wait", "--wait-timeout", "120"}
	if _, err := d.compose(ctx, dir, m.ID, append(upArgs, "gateway-service")...); err != nil {
		return fmt.Errorf("start private lab gateway and databases with revision schemas: %w", err)
	}
	beforePublication, err := d.ownedResources(ctx, *m)
	if err != nil {
		return err
	}
	if err := verifyLiveNetworks(beforePublication, *m); err != nil {
		return err
	}
	if _, err := verifyLabContainerPorts(beforePublication, *m, false); err != nil {
		return err
	}
	d, err = d.recheckPublicationDaemon(ctx, dir)
	if err != nil {
		return err
	}
	if err := verifyGatewayGenerationMount(ctx, d, dir, beforePublication, m.Generation); err != nil {
		return err
	}
	if _, err := d.compose(ctx, dir, m.ID, upArgs...); err != nil {
		return fmt.Errorf("start lab services: %w", err)
	}
	m.DaemonMutationPending = false
	if err := writeManifest(dir, *m); err != nil {
		return err
	}
	r, err := d.ownedResources(ctx, *m)
	if err != nil {
		return err
	}
	if err := verifyLiveNetworks(r, *m); err != nil {
		return err
	}
	urls, err := verifyLabContainerPorts(r, *m, true)
	if err != nil {
		return err
	}
	m.BrowserURL = urls[0]
	probeGateway, finishGateway := context.WithTimeout(ctx, rpcLimit)
	list, gatewayErr := runLabGateway(probeGateway, dir, d, r, gatewayOperation{Generation: m.Generation, Action: "requests", Limit: 1})
	finishGateway()
	if gatewayErr != nil || list.State != "ok" || list.Requests == nil || len(list.Requests) != 0 {
		return errors.Join(gatewayErr, errors.New("mounted lab client did not observe an empty sandbox queue"))
	}
	if len(urls) > 1 {
		addrs, err := net.InterfaceAddrs()
		if err != nil {
			return err
		}
		ipv6, err := ipv6BrowserProbeRequired(addrs)
		if err != nil {
			return err
		}
		if !ipv6 {
			urls = urls[:1]
		}
	}
	probe, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	for _, url := range urls {
		if err := waitForUI(probe, url, token); err != nil {
			return err
		}
	}
	return verifySourceSnapshot(ctx, m.Source, includeDirty)
}

func verifyGatewayGenerationMount(ctx context.Context, d dockerClient, dir string, r ownedResources, generation string) error {
	probe, cancel := context.WithTimeout(ctx, probeLimit)
	defer cancel()
	for _, c := range r.containers {
		if c.Config.Labels[serviceLabel] != "gateway-service" || !c.State.Running {
			continue
		}
		data, err := d.output(probe, dir, nil, nil, "exec", "--", c.ID, "/bin/cat", identityMount)
		if err == nil && string(data) == generation {
			return nil
		}
		return errors.Join(err, errors.New("private gateway could not read this host's generation mount"))
	}
	return errors.New("running private gateway was not found before publication")
}

func verifySourceSnapshot(ctx context.Context, expected sourceIdentity, includeDirty bool) error {
	actual, err := snapshotSource(ctx, expected.Worktree, includeDirty)
	if err != nil {
		return err
	}
	if actual != expected {
		return errors.New("checkout changed during lab startup; refusing Ready")
	}
	return nil
}

func ipv6BrowserProbeRequired(addrs []net.Addr) (bool, error) {
	var configured bool
	for _, addr := range addrs {
		var ip net.IP
		switch a := addr.(type) {
		case *net.IPNet:
			ip = a.IP
		case *net.IPAddr:
			ip = a.IP
		default:
			return false, errors.New("cannot identify local IPv6 interface addresses")
		}
		if ip.Equal(net.IPv6loopback) {
			return true, nil
		}
		if ip.To16() != nil && ip.To4() == nil && !ip.IsUnspecified() {
			configured = true
		}
	}
	if configured {
		return false, errors.New("this host has IPv6 but lacks the IPv6 loopback needed to verify the UI")
	}
	return false, nil
}

func waitForUI(ctx context.Context, url, token string) error {
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	client := http.Client{Transport: transport, Timeout: 3 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}
	var err error
	for {
		err = checkEmptyUI(ctx, &client, url, token)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("authenticated empty lab UI was not ready: %w", err)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func checkEmptyUI(ctx context.Context, c *http.Client, url, token string) error {
	fetch := func(path string, auth bool, wantType string) ([]byte, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+path, nil)
		if err != nil {
			return nil, err
		}
		if auth {
			req.SetBasicAuth("test", token)
		}
		resp, err := c.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if !auth {
			if resp.StatusCode != http.StatusUnauthorized || !strings.HasPrefix(strings.ToLower(resp.Header.Get("WWW-Authenticate")), "basic ") {
				return nil, fmt.Errorf("%s does not challenge unauthenticated access", path)
			}
			return nil, nil
		}
		if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), wantType) {
			return nil, fmt.Errorf("unexpected HTTP response %d on %s", resp.StatusCode, path)
		}
		return io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	}
	htmlPath, queuePath := "/queue/"+labQueue, "/api/queue/"+labQueue+"/requests"
	for _, path := range []string{htmlPath, queuePath} {
		if _, err := fetch(path, false, ""); err != nil {
			return err
		}
	}
	body, err := fetch(queuePath, true, "application/json")
	if err != nil {
		return err
	}
	var page struct {
		Requests []json.RawMessage
		NextHref *string
	}
	if err := json.Unmarshal(body, &page); err != nil {
		return err
	}
	if page.Requests == nil || len(page.Requests) != 0 || page.NextHref != nil {
		return errors.New("gateway did not report an empty sandbox queue")
	}
	_, err = fetch(htmlPath, true, "text/html")
	return err
}

func settleLabOnExit(ctx context.Context, dir string, m manifest, ownerLease *os.File) error {
	if m.DaemonMutationPending {
		m.State, m.BrowserURL = stateUnavailable, ""
		m.Diagnostic = "daemon operation did not finish verifiably; inspect and explicitly clean up this lab"
		return errors.Join(errors.New(m.Diagnostic), writeManifest(dir, m))
	}
	return stopLab(ctx, dir, m, ownerLease)
}

func stopLab(ctx context.Context, dir string, m manifest, ownerLease *os.File) error {
	m.State, m.BrowserURL = stateStopping, ""
	if err := writeManifest(dir, m); err != nil {
		return err
	}
	drain, cancel := context.WithTimeout(ctx, drainLimit)
	fence, err := lockSession(drain, dir, "mutation.lock")
	cancel()
	if err == nil {
		defer fence.Close()
		if m.Assets {
			var d dockerClient
			d, err = newDockerClient(ctx, dir, false)
			if err == nil {
				d.ownerLease = ownerLease
				err = d.removeLabResources(ctx, m)
			}
		}
	}
	if err == nil {
		err = removeLabBazelOutput(dir)
		for _, name := range []string{"password", "compose.json", "build", "git", "gates", "providers", "pause", "schema", "source-compose", "docker-cli", "web-image.tar", "mysql-image.tar", "gitsandbox", "client", "generation", "changes", "land-operations"} {
			err = errors.Join(err, os.RemoveAll(filepath.Join(dir, name)))
		}
	}
	m.State = stateStopped
	if err == nil {
		m.DaemonMutationPending = false
	}
	m.Diagnostic = ""
	if err != nil {
		m.State, m.Diagnostic = stateUnavailable, "shutdown incomplete; inspect diagnostics and explicitly clean stale resources"
	}
	return errors.Join(err, writeManifest(dir, m))
}

func cleanupStaleLab(ctx context.Context, dir string, m manifest) error {
	if m.State == stateStopped {
		return nil
	}
	live, err := ownerIsLive(dir, m)
	if err != nil {
		return err
	}
	if live {
		return errors.New("cleanup refuses an active session; interrupt its foreground owner")
	}
	ctx, cancel := context.WithTimeout(ctx, stopLimit)
	defer cancel()
	fence, err := lockSession(ctx, dir, "owner.lock")
	if err != nil {
		return err
	}
	defer fence.Close()
	fresh, err := readManifest(dir)
	if err != nil {
		return err
	}
	if fresh.Generation != m.Generation || fresh.Owner != m.Owner || fresh.Docker != m.Docker {
		return errors.New("session ownership changed before cleanup")
	}
	if fresh.State == stateStopped {
		return nil
	}
	if fresh.DaemonMutationPending {
		fresh.State, fresh.BrowserURL = stateUnavailable, ""
		fresh.Diagnostic = "interrupted daemon operation is still unconfirmed; the Docker administrator must reconcile this generation"
		return errors.Join(errors.New(fresh.Diagnostic), writeManifest(dir, fresh))
	}
	if fresh.Assets {
		d, err := newDockerClient(ctx, dir, false)
		if err != nil {
			return err
		}
		if _, err := d.ownedResources(ctx, fresh); err != nil {
			return err
		}
	}
	return stopLab(ctx, dir, fresh, fence)
}
