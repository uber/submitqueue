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
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	mergestrategypb "github.com/uber/submitqueue/api/base/mergestrategy/protopb"
	gitid "github.com/uber/submitqueue/platform/base/change/git"
	"github.com/uber/submitqueue/submitqueue/client"
)

const (
	clientMount           = "/run/submitqueue-ui-lab/client"
	gatewayControlCommand = "_gateway"
	rpcLimit              = 8 * time.Second
	maxObservation        = 100
)

// gatewayOperation carries one bounded request to the private gateway client.
type gatewayOperation struct {
	// Generation binds the operation to the mounted lab generation.
	Generation string `json:"generation"`
	// Action selects a Land submission or request lookup.
	Action string `json:"action"`
	// URIs contains the ordered, pinned changes in one submission.
	URIs []string `json:"change_uris,omitempty"`
	// Request selects an exact request; empty asks for a queue listing.
	Request string `json:"request_id,omitempty"`
	// Limit caps returned request or history records.
	Limit int `json:"limit,omitempty"`
}

// gatewayObservation contains the outcome and bounded data from the gateway.
type gatewayObservation struct {
	// State distinguishes a successful read from a submitted, denied, or unknown Land.
	State string `json:"state"`
	// Request is the opaque gateway request ID when known.
	Request string `json:"request_id,omitempty"`
	// Summary is the gateway summary for an exact request.
	Summary json.RawMessage `json:"summary,omitempty"`
	// Requests contains the summaries from a queue listing.
	Requests []json.RawMessage `json:"requests"`
	// History contains the bounded event history of an exact request.
	History []json.RawMessage `json:"history"`
	// Truncated reports that older history was omitted.
	Truncated bool `json:"history_truncated,omitempty"`
	// ErrorCode is a machine-readable failure classification, not a diagnostic message.
	ErrorCode string `json:"error_code,omitempty"`
}

// landReceipt records one submission attempt and its known gateway outcome.
type landReceipt struct {
	// ID is a session-local correlation ID, not a gateway idempotency key.
	ID string `json:"operation_id"`
	// Queue is the destination sandbox queue.
	Queue string `json:"queue"`
	// AttemptedAtMs is the submission attempt time in Unix milliseconds.
	AttemptedAtMs int64 `json:"attempted_at_ms"`
	// Changes contains the pinned changes in the requested stack order.
	Changes []sandboxChange `json:"changes"`
	// State is submitted, denied, or unknown.
	State string `json:"state"`
	// Request is the gateway request ID after a confirmed submission.
	Request string `json:"request_id,omitempty"`
	// Link locates the confirmed request in the lab UI.
	Link string `json:"browser_url,omitempty"`
	// ErrorCode classifies a denied or uncertain outcome.
	ErrorCode string `json:"error_code,omitempty"`
	// ReceiptWarning reports that the known gateway result could not be saved locally.
	ReceiptWarning string `json:"receipt_warning,omitempty"`
}

func stageLabClient(dir string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	path := filepath.Join(dir, "client")
	if err := stageFile(exe, path); err != nil {
		return err
	}
	return os.Chmod(path, 0o555)
}

func runGatewayControl(ctx context.Context, in io.Reader, out io.Writer) error {
	if _, err := os.Stat("/.dockerenv"); err != nil {
		return errors.New("gateway-only control is not available outside the lab gateway container")
	}
	generation, err := os.ReadFile(identityMount)
	if err != nil || len(generation) != 32 {
		return errors.New("gateway lab generation mount is absent or invalid")
	}
	var input gatewayOperation
	if err := decodeBoundedJSON(in, maxChangeInput, &input); err != nil {
		return err
	}
	if input.Generation != string(generation) {
		return errors.New("gateway control generation does not match the lab")
	}
	ctx, cancel := context.WithTimeout(ctx, rpcLimit)
	defer cancel()
	gw, err := client.New(client.Options{Addr: "127.0.0.1:8080"})
	if err != nil {
		return err
	}
	defer gw.Close()
	result, err := executeGatewayOperation(ctx, gw, input)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}

func executeGatewayOperation(ctx context.Context, gw *client.Client, input gatewayOperation) (gatewayObservation, error) {
	result := gatewayObservation{State: "ok"}
	switch input.Action {
	case "land":
		if len(input.URIs) == 0 || len(input.URIs) > maxChanges {
			return result, errors.New("invalid submission change count")
		}
		for _, uri := range input.URIs {
			id, err := gitid.ParseChangeID(uri)
			if err != nil || !strings.HasPrefix(id.Ref, "refs/heads/lab/") || uri != sandboxChangeURI(id.Ref, id.CommitSHA) || !changePattern.MatchString(strings.TrimPrefix(id.Ref, "refs/heads/lab/")) {
				return result, errors.New("gateway control accepts only exact lab Change URIs")
			}
		}
		sqid, err := gw.Land(ctx, labQueue, input.URIs, mergestrategypb.Strategy_DEFAULT)
		if err != nil {
			result.State, result.ErrorCode = landErrorState(status.Code(err)), status.Code(err).String()
			return result, nil
		}
		if sqid == "" {
			return gatewayObservation{State: "unknown", ErrorCode: "empty_response"}, nil
		}
		return gatewayObservation{State: "submitted", Request: sqid}, nil
	case "requests":
		if input.Limit < 1 || input.Limit > maxObservation {
			return result, errors.New("invalid observation limit")
		}
		if input.Request == "" {
			rows, err := gw.List(ctx, client.ListQuery{Queue: labQueue, Limit: input.Limit, PageSize: input.Limit})
			if err != nil {
				return result, err
			}
			result.Requests = make([]json.RawMessage, 0, len(rows))
			for _, row := range rows {
				data, err := marshalObservation(row)
				if err != nil {
					return result, err
				}
				result.Requests = append(result.Requests, data)
			}
			return result, nil
		}
		if !validRequestIdentity(input.Request) {
			return result, errors.New("invalid opaque request ID")
		}
		summary, err := gw.Summary(ctx, labQueue, input.Request)
		summaryMissing := status.Code(err) == codes.NotFound
		if err != nil && !summaryMissing {
			return result, err
		}
		result.Request = input.Request
		history, err := gw.History(ctx, labQueue, input.Request)
		if err != nil && status.Code(err) != codes.NotFound {
			return result, err
		}
		if summaryMissing {
			if len(history) == 0 {
				return gatewayObservation{State: "not_found", Request: input.Request}, nil
			}
			result.State = "history_only"
		} else {
			result.Summary, err = marshalObservation(summary)
			if err != nil {
				return result, err
			}
		}
		if len(history) > input.Limit {
			result.Truncated = true
			history = history[len(history)-input.Limit:]
		}
		result.History = make([]json.RawMessage, 0, len(history))
		for _, event := range history {
			data, err := marshalObservation(event)
			if err != nil {
				return result, err
			}
			result.History = append(result.History, data)
		}
		return result, nil
	default:
		return result, errors.New("unsupported gateway control action")
	}
}

func marshalObservation(message proto.Message) (json.RawMessage, error) {
	return (protojson.MarshalOptions{UseProtoNames: true}).Marshal(message)
}

func landErrorState(code codes.Code) string {
	switch code {
	case codes.InvalidArgument, codes.NotFound, codes.PermissionDenied, codes.Unauthenticated, codes.FailedPrecondition:
		return "denied"
	default:
		return "unknown"
	}
}

func validRequestIdentity(id string) bool {
	return id != "" && len(id) <= 512 && strings.IndexFunc(id, func(r rune) bool { return r < 32 || r == 127 }) == -1
}

func requestBrowserURL(base, request string) string {
	parts := strings.Split(request, "/")
	if strings.HasPrefix(request, "/") || strings.HasSuffix(request, "/") || strings.Contains(request, "//") {
		parts = []string{request}
	}
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
		if part == "." || part == ".." || strings.HasPrefix(part, "~") {
			parts[i] = "~" + parts[i]
		}
	}
	return base + "/queue/" + labQueue + "/request/" + strings.Join(parts, "/")
}

func runLabGateway(ctx context.Context, dir string, d dockerClient, resources ownedResources, input gatewayOperation) (gatewayObservation, error) {
	var result gatewayObservation
	var gateway string
	for _, c := range resources.containers {
		if c.Config.Labels[serviceLabel] == "gateway-service" {
			gateway = c.ID
		}
	}
	if gateway == "" {
		return result, errors.New("matching private gateway container not found")
	}
	payload, err := json.Marshal(input)
	if err != nil {
		return result, err
	}
	body, err := d.output(ctx, dir, nil, bytes.NewReader(payload), "exec", "--interactive", "--", gateway, clientMount, gatewayControlCommand)
	if err != nil {
		return result, err
	}
	if err := decodeBoundedJSON(bytes.NewReader(body), commandOutputLimit, &result); err != nil {
		return result, err
	}
	return result, nil
}

func submitSandboxChanges(ctx context.Context, dir string, m manifest, d dockerClient, resources ownedResources, ids []string) (landReceipt, error) {
	var receipt landReceipt
	if len(ids) == 0 || len(ids) > maxChanges {
		return receipt, errors.New("supply between one and twelve --change IDs")
	}
	receipt = landReceipt{ID: "land-" + randomHex(12), Queue: labQueue, AttemptedAtMs: time.Now().UnixMilli(), State: "unknown"}
	input := gatewayOperation{Generation: m.Generation, Action: "land"}
	seen := make(map[string]bool)
	for _, id := range ids {
		if seen[id] {
			return receipt, errors.New("a stack cannot submit the same change twice")
		}
		seen[id] = true
		change, err := loadPinnedChange(ctx, dir, id)
		if err != nil {
			return receipt, err
		}
		receipt.Changes = append(receipt.Changes, change)
		input.URIs = append(input.URIs, change.URI)
	}
	if err := writePrivateJSON(dir, "land-operations", receipt.ID, receipt); err != nil {
		return receipt, err
	}
	result, err := runLabGateway(ctx, dir, d, resources, input)
	if err != nil {
		receipt.ErrorCode = "unverified_rpc_outcome"
		return receipt, nil
	}
	switch result.State {
	case "denied", "unknown":
		receipt.State, receipt.ErrorCode = result.State, result.ErrorCode
	case "submitted":
		if !validRequestIdentity(result.Request) {
			return receipt, nil
		}
		receipt.State, receipt.Request = result.State, result.Request
		receipt.Link = requestBrowserURL(m.BrowserURL, result.Request)
	default:
		return receipt, nil
	}
	if err := writePrivateJSON(dir, "land-operations", receipt.ID, receipt); err != nil {
		receipt.ReceiptWarning = "gateway outcome is known but local receipt update failed"
	}
	return receipt, nil
}
