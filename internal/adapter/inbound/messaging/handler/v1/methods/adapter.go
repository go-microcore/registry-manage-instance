// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package methods

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/vmihailenco/msgpack"
	"go.microcore.dev/registry-service/pkg/port/inbound/methods"
	"go.microcore.dev/runtime/messaging"
)

type (
	// Methods defines the interface for the methods messaging handler adapter.
	Methods interface {
		Sync(ctx context.Context, _ []byte) error
	}

	// AdapterConfig provides methods messaging adapter handler configuration.
	AdapterConfig struct {
		Logger           *slog.Logger
		Service          methods.Methods
		MessagingManager messaging.Manager
	}

	// Adapter handles incoming methods delivery requests.
	Adapter struct {
		logger           *slog.Logger
		service          methods.Methods
		messagingManager messaging.Manager
	}
)

const (
	snapshotChannel = "registry:sync:methods:snapshot"
)

// NewAdapter returns a new messaging delivery adapter.
func NewAdapter(config *AdapterConfig) (*Adapter, error) {
	// Validate
	if config == nil {
		return nil, errors.New("config is nil")
	}

	if config.Logger == nil {
		return nil, errors.New("logger is nil")
	}

	if config.Service == nil {
		return nil, errors.New("service is nil")
	}

	if config.MessagingManager == nil {
		return nil, errors.New("messaging manager is nil")
	}

	return &Adapter{
		logger:           config.Logger,
		service:          config.Service,
		messagingManager: config.MessagingManager,
	}, nil
}

// Sync publishes a snapshot of registry methods to synchronize state across replicas.
func (a *Adapter) Sync(ctx context.Context, _ []byte) error {
	// Search methods
	results, err := a.service.SearchMethods(
		ctx,
		methods.SearchMethodsData{},
	)
	if err != nil {
		return fmt.Errorf("search methods: %w", err)
	}

	// Marshal methods
	body, err := msgpack.Marshal(results.Methods)
	if err != nil {
		return fmt.Errorf("marshal methods: %w", err)
	}

	// Sync snapshot
	if err := a.messagingManager.RawPublish(
		ctx,
		snapshotChannel,
		messaging.RawMessage{
			Descriptor: messaging.Descriptor{
				Namespace: "Interceptor",
				Resource:  "Methods",
				Action:    "UpdateSnapshot",
			},
			Headers: messaging.Headers{},
			Body:    body,
		},
	); err != nil {
		return fmt.Errorf("update snapshot: %w", err)
	}

	return nil
}
