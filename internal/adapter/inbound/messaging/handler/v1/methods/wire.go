//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package methods

import (
	"fmt"
	"log/slog"

	"github.com/google/wire"
	"go.microcore.dev/registry-service/pkg/port/inbound/methods"
	"go.microcore.dev/runtime/log"
	"go.microcore.dev/runtime/messaging"
)

type Options struct {
	Service          methods.Methods
	MessagingManager messaging.Manager
}

func Init(opts *Options) (Methods, error) {
	wire.Build(
		newLogger,
		newAdapter,
	)
	return nil, nil
}

func newLogger() *slog.Logger {
	return log.New("adapter/inbound/messaging/handler/v1/methods")
}

func newAdapter(
	opts *Options,
	logger *slog.Logger,
) (Methods, error) {
	a, err := NewAdapter(
		&AdapterConfig{
			Logger:           logger,
			Service:          opts.Service,
			MessagingManager: opts.MessagingManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("new inbound adapter messaging methods: %w", err)
	}

	return a, nil
}
