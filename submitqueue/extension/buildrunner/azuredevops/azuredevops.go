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

// Package azuredevops runs speculative builds through Azure Pipelines.
package azuredevops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	phttp "github.com/uber/submitqueue/platform/http"
	"github.com/uber/submitqueue/submitqueue/core/changeset"
	"github.com/uber/submitqueue/submitqueue/entity"
	"github.com/uber/submitqueue/submitqueue/extension/buildrunner"
)

// Params binds a queue to its Azure pipeline definition.
type Params struct {
	// Config identifies the SubmitQueue queue.
	Config buildrunner.Config
	// Client resolves requests relative to the Azure DevOps project URL.
	Client *http.Client
	// Token is the Azure DevOps personal access token.
	Token string
	// PipelineID is the numeric Azure Pipelines identifier as a string.
	PipelineID string
	// Ref is the trusted pipeline source branch, defaulting to refs/heads/main.
	Ref string
	// Resolver loads the ordered changes in each batch.
	Resolver changeset.Resolver
}

type runner struct {
	params Params
}

// NewBuildRunner constructs a runner for one queue and pipeline.
func NewBuildRunner(params Params) buildrunner.BuildRunner {
	if params.Ref == "" {
		params.Ref = "refs/heads/main"
	}
	return &runner{params: params}
}

func (r *runner) Trigger(ctx context.Context, base []entity.Batch, head entity.Batch, metadata entity.BuildMetadata) (entity.BuildID, error) {
	baseURIs, err := r.batchURIParameter(ctx, base)
	if err != nil {
		return entity.BuildID{}, fmt.Errorf("azure devops: resolve base: %w", err)
	}
	headURIs, err := r.batchURIParameter(ctx, []entity.Batch{head})
	if err != nil {
		return entity.BuildID{}, fmt.Errorf("azure devops: resolve head: %w", err)
	}
	if metadata == nil {
		metadata = entity.BuildMetadata{}
	}
	meta, err := json.Marshal(metadata)
	if err != nil {
		return entity.BuildID{}, fmt.Errorf("azure devops: encode metadata: %w", err)
	}

	queued, err := r.requestBuild(ctx, http.MethodPost, "/_apis/pipelines/"+r.params.PipelineID+"/runs", runPipelineRequest{
		Resources: runResources{
			Repositories: map[string]repositoryResource{"self": {RefName: r.params.Ref}},
		},
		TemplateParameters: map[string]string{
			"sq_base_uris": baseURIs,
			"sq_head_uris": headURIs,
			"sq_queue":     r.params.Config.QueueName,
			"sq_metadata":  string(meta),
		},
	})
	if err != nil {
		return entity.BuildID{}, err
	}
	return entity.BuildID{ID: strconv.FormatInt(queued.ID, 10)}, nil
}

func (r *runner) batchURIParameter(ctx context.Context, batches []entity.Batch) (string, error) {
	changes, err := buildrunner.ResolveBatches(ctx, r.params.Resolver, batches)
	if err != nil {
		return "", err
	}
	uris, err := json.Marshal(buildrunner.ChangeURIs(changes))
	return string(uris), err
}

func (r *runner) Status(ctx context.Context, id entity.BuildID) (entity.BuildStatus, entity.BuildMetadata, error) {
	path, err := buildPath(id)
	if err != nil {
		return entity.BuildStatusUnknown, nil, err
	}
	build, err := r.requestBuild(ctx, http.MethodGet, path, nil)
	if err != nil {
		return entity.BuildStatusUnknown, nil, err
	}
	status, err := build.queueStatus()
	if err != nil {
		return entity.BuildStatusUnknown, nil, err
	}
	return status, entity.BuildMetadata{"url": build.Links.Web.Href}, nil
}

func (r *runner) Cancel(ctx context.Context, id entity.BuildID) error {
	path, err := buildPath(id)
	if err != nil {
		return err
	}
	build, err := r.requestBuild(ctx, http.MethodGet, path, nil)
	if err != nil || build.stoppingOrCompleted() {
		return err
	}

	_, err = r.requestBuild(ctx, http.MethodPatch, path, map[string]string{"status": "cancelling"})
	var rejection *phttp.StatusError
	if errors.As(err, &rejection) && (rejection.StatusCode == http.StatusBadRequest || rejection.StatusCode == http.StatusConflict) {
		// The build may have finished, or another poller cancelled it, since
		// the GET. Only suppress the rejection if Azure confirms that state.
		current, readErr := r.requestBuild(ctx, http.MethodGet, path, nil)
		if readErr != nil {
			return readErr
		}
		if current.stoppingOrCompleted() {
			return nil
		}
	}
	return err
}
