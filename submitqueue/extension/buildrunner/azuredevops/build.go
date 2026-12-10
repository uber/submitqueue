// Copyright (c) 2025 Uber Technologies, Inc.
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

package azuredevops

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"

	phttp "github.com/uber/submitqueue/platform/http"
	"github.com/uber/submitqueue/submitqueue/entity"
)

type runPipelineRequest struct {
	Resources          runResources      `json:"resources"`
	TemplateParameters map[string]string `json:"templateParameters"`
}

type runResources struct {
	Repositories map[string]repositoryResource `json:"repositories"`
}

type repositoryResource struct {
	RefName string `json:"refName"`
}

type buildResponse struct {
	ID     int64  `json:"id"`
	Status string `json:"status"`
	Result string `json:"result"`
	Links  struct {
		Web struct {
			Href string `json:"href"`
		} `json:"web"`
	} `json:"_links"`
}

func buildPath(id entity.BuildID) (string, error) {
	number, err := strconv.ParseInt(id.ID, 10, 64)
	if err != nil || number <= 0 {
		return "", fmt.Errorf("azure devops: invalid build ID %q", id.ID)
	}
	return "/_apis/build/builds/" + strconv.FormatInt(number, 10), nil
}

func (b buildResponse) stoppingOrCompleted() bool {
	return b.Status == "cancelling" || b.Status == "completed"
}

func (b buildResponse) queueStatus() (entity.BuildStatus, error) {
	switch b.Status {
	case "notStarted", "postponed":
		return entity.BuildStatusAccepted, nil
	case "inProgress", "cancelling":
		return entity.BuildStatusRunning, nil
	case "completed":
		switch b.Result {
		case "succeeded":
			return entity.BuildStatusSucceeded, nil
		case "failed", "partiallySucceeded":
			return entity.BuildStatusFailed, nil
		case "canceled":
			return entity.BuildStatusCancelled, nil
		}
		return entity.BuildStatusUnknown, fmt.Errorf("azure devops: completed build %d has unrecognized result %q", b.ID, b.Result)
	case "":
		return entity.BuildStatusUnknown, fmt.Errorf("azure devops: build %d missing status", b.ID)
	default:
		return entity.BuildStatusUnknown, nil
	}
}

func (r *runner) requestBuild(ctx context.Context, method, path string, payload any) (buildResponse, error) {
	var body []byte
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return buildResponse{}, fmt.Errorf("azure devops: encode build request: %w", err)
		}
		body = data
	}
	code, response, err := phttp.SendRequest(ctx, r.params.Client, method, path+"?api-version=7.1", body, func(req *http.Request) {
		req.SetBasicAuth("", r.params.Token)
		req.Header.Set("Accept", "application/json")
		if payload != nil {
			req.Header.Set("Content-Type", "application/json")
		}
	})
	if err != nil {
		return buildResponse{}, fmt.Errorf("azure devops: %s %s: %w", method, path, err)
	}
	if code < 200 || code >= 300 {
		return buildResponse{}, fmt.Errorf("azure devops: %s %s: %w", method, path, phttp.NewStatusError(code, response))
	}
	var build buildResponse
	if err := json.Unmarshal(response, &build); err != nil {
		return buildResponse{}, fmt.Errorf("azure devops: decode build: %w", err)
	}
	if build.ID <= 0 {
		return buildResponse{}, fmt.Errorf("azure devops: %s %s returned no positive build ID", method, path)
	}
	return build, nil
}
