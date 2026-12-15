// Copyright 2026 The Agent Substrate Authors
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
	"fmt"

	"cloud.google.com/go/storage"
	"go.ate.dev/substrate/internal/objectstore"
	"go.ate.dev/substrate/pkg/objectstorage"
)

func main() {
	// On GCS every transfer runs on a token scoped to its actor, from the
	// exchange. S3 has no per-actor credential and keeps the pod's own.
	run(options{Backend: &Backend{
		Node:             objectstorage.NewFromEnv,
		Control:          newObjectStore,
		AssetScheme:      assetScheme(),
		ActorCredentials: !objectstorage.UsesS3(),
	}})
}

// newObjectStore builds the client the control plugin manages snapshot
// prefixes with, on the same backend objectstorage.NewFromEnv selects for the
// node plugin. It builds its own GCS client because objectstorage's carries a
// retry policy scoped to that package.
func newObjectStore(ctx context.Context) (objectstore.Store, error) {
	if objectstorage.UsesS3() {
		client, err := objectstorage.NewS3ClientFromEnv(ctx)
		if err != nil {
			return nil, err
		}
		return objectstore.NewS3(client), nil
	}
	// GCS is currently the default, TODO: we assume workload identity / ADC
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("creating GCS client: %w", err)
	}
	return objectstore.NewGCS(client), nil
}

// assetScheme is the asset URI scheme the node plugin serves: its backend's,
// as objectstorage.NewFromEnv selects it.
func assetScheme() string {
	if objectstorage.UsesS3() {
		return "s3"
	}
	return "gs"
}
