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

// Package githubtestrepo gives tests real pull requests on github.com to land.
//
// The GitHub merger and the GitHub change provider talk to GitHub's REST API,
// and only real pull requests show what that API actually does — an in-process
// fake encodes only our reading of the docs. The suites that verify them (the
// merger extension test and TestGitHubLandE2E) share this package to open
// branches and pull requests, link them into stacks, push a new head, read back
// whether GitHub merged them and with which commit, and remove what they opened.
//
// New skips the calling test unless SQ_GITHUB_TOKEN and SQ_GITHUB_TEST_REPO
// ("owner/repo") are set, so runs without the credential never touch GitHub.
// Where the credential is expected — SQ_GITHUB_TEST_REQUIRED=true, which CI sets
// on every run that can read its secrets — a missing one fails the test instead,
// so a deleted secret cannot quietly turn these suites into skips. A token GitHub
// rejects (expired or revoked) always fails. Each fixture merges into its own
// target branch under sq-it/<run id>/; its pull requests and branches are removed
// when the test ends, without changing the repository's default branch.
package githubtestrepo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/uber/submitqueue/platform/githubapi"
	phttp "github.com/uber/submitqueue/platform/http"
)

const (
	maxAttempts = 4
	// retryBaseDelay is the first backoff when a retry has no Retry-After; each
	// further retry doubles it.
	retryBaseDelay = time.Second
)

const (
	// TokenEnv names the variable holding a token with write access to the
	// test repository.
	TokenEnv = "SQ_GITHUB_TOKEN"
	// RepoEnv names the variable holding the test repository, "owner/repo".
	RepoEnv = "SQ_GITHUB_TEST_REPO"
	// RequiredEnv names the variable that, when "true", makes a missing
	// TokenEnv or RepoEnv fail the test rather than skip it.
	RequiredEnv = "SQ_GITHUB_TEST_REQUIRED"

	// Host is the GitHub instance the test repository's change URIs name.
	Host = "github.com"
	// APIBaseURL is the REST API root for Host.
	APIBaseURL = "https://api.github.com"
)

// TestRepo creates fixtures in the test repository and removes them when the
// test ends.
type TestRepo struct {
	t          testing.TB
	httpClient *http.Client
	token      string
	owner      string
	repo       string
	trunk      string
	runID      string
	branches   []string
	pulls      []int
}

// Pull is a fixture pull request.
type Pull struct {
	// Number is the pull request number.
	Number int
	// Branch is the pull request's head branch.
	Branch string
	// Head is the head commit the pull request was opened at.
	Head string
}

// New returns a TestRepo for the configured repository. When the credential or
// repository is not configured it skips the test, or fails it if RequiredEnv is
// "true".
func New(t testing.TB) *TestRepo {
	t.Helper()
	token, ownerRepo := os.Getenv(TokenEnv), os.Getenv(RepoEnv)
	if token == "" || ownerRepo == "" {
		if os.Getenv(RequiredEnv) == "true" {
			require.FailNowf(t, "GitHub test repository not configured",
				"%s=true but %s or %s is empty; check the CI secret", RequiredEnv, TokenEnv, RepoEnv)
		}
		t.Skipf("set %s and %s=owner/repo to run against github.com", TokenEnv, RepoEnv)
	}
	owner, repo, ok := strings.Cut(ownerRepo, "/")
	require.True(t, ok, "%s must be owner/repo", RepoEnv)

	httpClient, err := phttp.NewClient(APIBaseURL)
	require.NoError(t, err)
	httpClient.Timeout = 30 * time.Second
	httpClient.Transport = &oauth2.Transport{
		Source: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: token}),
		Base:   httpClient.Transport,
	}

	r := &TestRepo{
		t:          t,
		httpClient: httpClient,
		token:      token,
		owner:      owner,
		repo:       repo,
		runID:      fmt.Sprintf("%d", time.Now().UnixNano()),
	}
	var repoInfo struct {
		DefaultBranch string `json:"default_branch"`
	}
	r.call(http.MethodGet, r.path(""), nil, &repoInfo)
	t.Cleanup(r.cleanup)
	r.trunk = fmt.Sprintf("sq-it/%s/target", r.runID)
	r.createBranchAt(r.trunk, r.branchSHA(repoInfo.DefaultBranch))
	r.branches = append(r.branches, r.trunk)
	return r
}

// HTTPClient is an authenticated client rooted at APIBaseURL.
func (r *TestRepo) HTTPClient() *http.Client { return r.httpClient }

// Token is the credential the test repository is reached with.
func (r *TestRepo) Token() string { return r.token }

// Owner is the test repository's owner.
func (r *TestRepo) Owner() string { return r.owner }

// Repo is the test repository's name.
func (r *TestRepo) Repo() string { return r.repo }

// Trunk is this fixture's isolated merge-target branch.
func (r *TestRepo) Trunk() string { return r.trunk }

// RunID uniquely names this test run's fixtures.
func (r *TestRepo) RunID() string { return r.runID }

// URI is the change URI naming p at the head it was opened with.
func (r *TestRepo) URI(p Pull) string {
	return fmt.Sprintf("github://%s/%s/%s/pull/%d/%s", Host, r.owner, r.repo, p.Number, p.Head)
}

// URIs is URI for each pull request, in order.
func (r *TestRepo) URIs(pulls ...Pull) []string {
	uris := make([]string, 0, len(pulls))
	for _, p := range pulls {
		uris = append(uris, r.URI(p))
	}
	return uris
}

// OpenStack opens n pull requests, each adding its own file, the first based on
// the trunk and each later one on the branch below it, and links them into a
// GitHub stack.
func (r *TestRepo) OpenStack(name string, n int) []Pull {
	pulls := r.OpenChain(name, n)
	numbers := make([]int, 0, n)
	for _, p := range pulls {
		numbers = append(numbers, p.Number)
	}
	r.call(http.MethodPost, r.path("/stacks"), map[string]any{"pull_requests": numbers}, nil)
	return pulls
}

// OpenChain opens n pull requests stacked by base branch without creating a
// GitHub stack. Each branch is created at the previous pull request's known
// head rather than at a re-read of its ref, which a lagging read could return
// stale and so break the chain's linear history.
func (r *TestRepo) OpenChain(name string, n int) []Pull {
	r.t.Helper()
	pulls := make([]Pull, 0, n)
	base, baseSHA := r.trunk, r.branchSHA(r.trunk)
	for i := 1; i <= n; i++ {
		p := r.openPullFrom(fmt.Sprintf("%s-%d", name, i), base, baseSHA)
		pulls = append(pulls, p)
		base, baseSHA = p.Branch, p.Head
	}
	return pulls
}

// OpenPull opens one pull request against base that adds a file unique to it.
func (r *TestRepo) OpenPull(name, base string) Pull {
	r.t.Helper()
	return r.openPullFrom(name, base, r.branchSHA(base))
}

func (r *TestRepo) branchSHA(branch string) string {
	r.t.Helper()
	var ref struct {
		Object struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}
	r.call(http.MethodGet, r.path("/git/ref/heads/"+branch), nil, &ref)
	return ref.Object.SHA
}

func (r *TestRepo) openPullFrom(name, base, baseSHA string) Pull {
	r.t.Helper()
	branch := fmt.Sprintf("sq-it/%s/%s", r.runID, name)
	r.createBranchAt(branch, baseSHA)
	r.branches = append(r.branches, branch)

	head := r.CommitFile(branch, r.FilePath(name), name)
	number := r.createPull(name, branch, base)
	r.pulls = append(r.pulls, number)
	return Pull{Number: number, Branch: branch, Head: head}
}

// createBranchAt treats an "already exists" 422 as an earlier attempt having
// landed; fixture branch names carry the run ID, so nothing else owns the ref.
func (r *TestRepo) createBranchAt(branch, sha string) {
	r.t.Helper()
	path := r.path("/git/refs")
	code, resp := r.send(http.MethodPost, path, map[string]string{"ref": "refs/heads/" + branch, "sha": sha}, nil)
	if code == http.StatusUnprocessableEntity && strings.Contains(resp, "already exists") {
		require.Equal(r.t, sha, r.branchSHA(branch), "branch %s exists at a different commit", branch)
		return
	}
	require.True(r.t, code >= 200 && code < 300, "POST %s: status %d: %s", path, code, resp)
}

// createPull treats an "already exists" 422 as an earlier attempt having landed,
// like createBranchAt.
func (r *TestRepo) createPull(name, branch, base string) int {
	r.t.Helper()
	path := r.path("/pulls")
	var pr struct {
		Number int `json:"number"`
	}
	code, resp := r.send(http.MethodPost, path, map[string]string{
		"title": fmt.Sprintf("sq integration %s (%s)", name, r.runID),
		"head":  branch,
		"base":  base,
		"body":  "Opened by a SubmitQueue integration test; closed or merged automatically.",
	}, &pr)
	if code == http.StatusUnprocessableEntity && strings.Contains(resp, "already exists") {
		var open []struct {
			Number int `json:"number"`
		}
		query := url.Values{"head": {r.owner + ":" + branch}, "state": {"open"}}
		r.call(http.MethodGet, r.path("/pulls?"+query.Encode()), nil, &open)
		require.Len(r.t, open, 1, "pull request for branch %s after 422: %s", branch, resp)
		return open[0].Number
	}
	require.True(r.t, code >= 200 && code < 300, "POST %s: status %d: %s", path, code, resp)
	return pr.Number
}

// FilePath is the path of the file a fixture named name adds.
func (r *TestRepo) FilePath(name string) string {
	return fmt.Sprintf("sq-it/%s/%s.txt", r.runID, name)
}

// CommitFile writes a file on branch and returns the commit that wrote it. A
// transient failure retries the read-then-write as a unit; a file already
// holding the content is not rewritten and its last commit is returned.
func (r *TestRepo) CommitFile(branch, path, content string) string {
	r.t.Helper()
	want := content + "\n"
	body := map[string]string{
		"message": "sq integration " + path,
		"content": base64.StdEncoding.EncodeToString([]byte(want)),
		"branch":  branch,
	}
	payload, err := json.Marshal(body)
	require.NoError(r.t, err)
	for attempt := 1; ; attempt++ {
		var existing struct {
			SHA     string `json:"sha"`
			Content string `json:"content"`
		}
		if code, _ := r.send(http.MethodGet, r.path("/contents/"+path+"?ref="+branch), nil, &existing); code == http.StatusOK {
			if got, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(existing.Content, "\n", "")); err == nil && string(got) == want {
				if head := r.lastCommitTouching(branch, path); head != "" {
					return head
				}
				require.Less(r.t, attempt, maxAttempts, "no commit on %s writes %s", branch, path)
				r.wait(retryBaseDelay << (attempt - 1))
				continue
			}
			body["sha"] = existing.SHA
			payload, err = json.Marshal(body)
			require.NoError(r.t, err)
		}
		resp, err := r.sendOnce(http.MethodPut, r.path("/contents/"+path), payload)
		if err == nil && resp.code >= 200 && resp.code < 300 {
			var out struct {
				Commit struct {
					SHA string `json:"sha"`
				} `json:"commit"`
			}
			require.NoError(r.t, json.Unmarshal(resp.body, &out), "PUT %s", path)
			return out.Commit.SHA
		}
		delay, retry := r.retryDelay(resp, err, attempt)
		require.True(r.t, retry, "PUT %s: status %d: %s (error: %v)", path, resp.code, resp.body, err)
		r.t.Logf("retrying PUT %s: status %d, attempt %d (error: %v)", path, resp.code, attempt, err)
		r.wait(delay)
	}
}

// lastCommitTouching asks for the commit that wrote path, not the branch head,
// because a branch read can lag the write; "" means it is not visible yet.
func (r *TestRepo) lastCommitTouching(branch, path string) string {
	r.t.Helper()
	var commits []struct {
		SHA string `json:"sha"`
	}
	query := url.Values{"sha": {branch}, "path": {path}, "per_page": {"1"}}
	r.call(http.MethodGet, r.path("/commits?"+query.Encode()), nil, &commits)
	if len(commits) == 0 {
		return ""
	}
	return commits[0].SHA
}

// AwaitPullHead waits until GitHub reports head as the pull request's head. A
// push reaches the pull request asynchronously, so a staleness check run before
// that would compare against the old head. Bounded by the test runner's
// timeout.
func (r *TestRepo) AwaitPullHead(number int, head string) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		var pr struct {
			Head struct {
				SHA string `json:"sha"`
			} `json:"head"`
		}
		r.call(http.MethodGet, r.path(fmt.Sprintf("/pulls/%d", number)), nil, &pr)
		if pr.Head.SHA == head {
			return
		}
		<-ticker.C
	}
}

// PullState is what GitHub reports about a fixture pull request.
type PullState struct {
	// State is "open" or "closed".
	State string `json:"state"`
	// Merged reports whether the pull request was merged.
	Merged bool `json:"merged"`
}

// PullState reads a pull request's current state.
func (r *TestRepo) PullState(number int) PullState {
	var st PullState
	r.call(http.MethodGet, r.path(fmt.Sprintf("/pulls/%d", number)), nil, &st)
	return st
}

// MergeCommit is the commit GitHub's merged event records for a pull request,
// or "" when it has none.
func (r *TestRepo) MergeCommit(number int) string {
	var events []struct {
		Event    string `json:"event"`
		CommitID string `json:"commit_id"`
	}
	r.call(http.MethodGet, r.path(fmt.Sprintf("/issues/%d/events?per_page=100", number)), nil, &events)
	for _, e := range events {
		if e.Event == "merged" {
			return e.CommitID
		}
	}
	return ""
}

// FileOnTrunk reports whether path exists on the trunk.
func (r *TestRepo) FileOnTrunk(path string) bool {
	code, _ := r.send(http.MethodGet, r.path("/contents/"+path+"?ref="+r.trunk), nil, nil)
	return code == http.StatusOK
}

// cleanup closes every fixture pull request still open and deletes every
// fixture branch. Failures are logged, not fatal: a leftover branch in the
// test repository is harmless and must not mask the test's own result.
func (r *TestRepo) cleanup() {
	// Every fixture pull request is closed without first reading its state: a
	// failed read must not stop cleanup, and closing a merged or already closed
	// one is a harmless rejection.
	for _, n := range r.pulls {
		r.cleanupRequest(http.MethodPatch, r.path(fmt.Sprintf("/pulls/%d", n)), map[string]string{"state": "closed"})
	}
	for _, b := range r.branches {
		r.cleanupRequest(http.MethodDelete, r.path("/git/refs/heads/"+b), nil)
	}
}

// cleanupRequest sends one cleanup request and logs, rather than fails on, a
// rejection, so one bad fixture cannot strand the rest. A 422 is GitHub saying
// the pull request is already merged or closed, or the branch already gone.
func (r *TestRepo) cleanupRequest(method, path string, body any) {
	if code, resp := r.send(method, path, body, nil); (code < 200 || code >= 300) && code != http.StatusUnprocessableEntity {
		r.t.Logf("cleanup %s %s: status %d: %s", method, path, code, resp)
	}
}

func (r *TestRepo) path(suffix string) string {
	return "/repos/" + r.owner + "/" + r.repo + suffix
}

// call sends a request and fails the test on a non-2xx answer.
func (r *TestRepo) call(method, path string, body, out any) {
	r.t.Helper()
	code, resp := r.send(method, path, body, out)
	require.True(r.t, code >= 200 && code < 300, "%s %s: status %d: %s", method, path, code, resp)
}

type response struct {
	code   int
	body   []byte
	header http.Header
}

// send retries transient failures; see retryDelay for which. It returns status
// 0 when every attempt failed at the transport.
func (r *TestRepo) send(method, path string, body, out any) (int, string) {
	r.t.Helper()
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		require.NoError(r.t, err)
	}
	for attempt := 1; ; attempt++ {
		resp, err := r.sendOnce(method, path, payload)
		delay, retry := r.retryDelay(resp, err, attempt)
		if !retry {
			if err != nil {
				r.t.Logf("%s %s: %v", method, path, err)
				return 0, ""
			}
			if out != nil && resp.code >= 200 && resp.code < 300 && len(resp.body) > 0 {
				require.NoError(r.t, json.Unmarshal(resp.body, out), "%s %s", method, path)
			}
			return resp.code, string(resp.body)
		}
		r.t.Logf("retrying %s %s: status %d, attempt %d (error: %v)", method, path, resp.code, attempt, err)
		r.wait(delay)
	}
}

func (r *TestRepo) sendOnce(method, path string, payload []byte) (response, error) {
	var reader io.Reader
	if payload != nil {
		reader = strings.NewReader(string(payload))
	}
	req, err := http.NewRequestWithContext(context.Background(), method, path, reader)
	if err != nil {
		return response{}, err
	}
	githubapi.SetRESTHeaders(req)
	resp, err := r.httpClient.Do(req)
	if err != nil {
		return response{}, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return response{}, err
	}
	return response{code: resp.StatusCode, body: respBody, header: resp.Header}, nil
}

// retryDelay retries transport errors, 500/502/503/504, and a 403 or 429 carrying
// Retry-After (a secondary rate limit); without one, waiting cannot help.
func (r *TestRepo) retryDelay(resp response, err error, attempt int) (time.Duration, bool) {
	if attempt >= maxAttempts {
		return 0, false
	}
	backoff := retryBaseDelay << (attempt - 1)
	retryAfter, hasRetryAfter := time.Duration(0), false
	if secs, parseErr := strconv.Atoi(resp.header.Get("Retry-After")); parseErr == nil && secs >= 0 {
		retryAfter, hasRetryAfter = time.Duration(secs)*time.Second, true
	}
	switch {
	case err != nil:
		return backoff, true
	case resp.code == http.StatusForbidden || resp.code == http.StatusTooManyRequests:
		if !hasRetryAfter {
			return 0, false
		}
		return retryAfter, true
	case resp.code == http.StatusInternalServerError, resp.code == http.StatusBadGateway,
		resp.code == http.StatusServiceUnavailable, resp.code == http.StatusGatewayTimeout:
		if hasRetryAfter {
			return retryAfter, true
		}
		return backoff, true
	}
	return 0, false
}

// wait fails the test rather than sleep into the test deadline, leaving room for
// the retried request's own timeout; with no deadline the runner's timeout bounds it.
func (r *TestRepo) wait(d time.Duration) {
	r.t.Helper()
	if t, ok := r.t.(interface{ Deadline() (time.Time, bool) }); ok {
		if deadline, ok := t.Deadline(); ok {
			remaining := time.Until(deadline)
			require.Less(r.t, d+r.httpClient.Timeout, remaining,
				"retry wait %s plus request timeout %s exceeds the remaining test time (%s)", d, r.httpClient.Timeout, remaining)
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	<-timer.C
}
