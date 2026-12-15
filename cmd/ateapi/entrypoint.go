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

	"go.ate.dev/substrate/cmd/ateapi/internal/authz"
	"go.ate.dev/substrate/pkg/client/clientset/versioned"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func main() {
	run(options{NewKubeClients: newKubeClients, OpenBackend: openPostgresBackend})
}

// openPostgresBackend connects to PostgreSQL and serves OpenFGA from the same
// database, with the store writing AccessPolicy tuples.
func openPostgresBackend(ctx context.Context, owners []string, system authz.SystemPrincipals) (Backend, error) {
	persistence, err := connectStore(ctx)
	if err != nil {
		return Backend{}, err
	}
	pool := persistence.Pool()
	fgaServer, err := authz.NewOpenFGAServer(pool)
	if err != nil {
		persistence.Close()
		pool.Close()
		return Backend{}, fmt.Errorf("creating OpenFGA server: %w", err)
	}
	closeBackend := func() {
		fgaServer.Close()
		// Backends may run background maintenance rooted in their own
		// context (atepg's outbox maintenance loop); stop it before closing
		// pool.
		persistence.Close()
		pool.Close()
	}
	authorizer, policyManager, err := authz.New(ctx, pool, fgaServer, owners, system)
	if err != nil {
		closeBackend()
		return Backend{}, fmt.Errorf("initializing OpenFGA authz: %w", err)
	}
	persistence.SetPolicyManager(policyManager)
	return Backend{Store: persistence, Authorizer: authorizer, Ping: persistence.Ping, Close: closeBackend}, nil
}

// newKubeClients builds the Kubernetes clientsets from in-cluster config.
func newKubeClients() (kubernetes.Interface, versioned.Interface, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, nil, fmt.Errorf("get cluster config: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, nil, fmt.Errorf("create clientset: %w", err)
	}
	ateClient, err := versioned.NewForConfig(config)
	if err != nil {
		return nil, nil, fmt.Errorf("create ate clientset: %w", err)
	}
	return clientset, ateClient, nil
}
