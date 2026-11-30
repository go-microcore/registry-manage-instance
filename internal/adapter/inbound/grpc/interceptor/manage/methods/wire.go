//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package methods

import (
	"fmt"

	"github.com/google/wire"
	methodss "go.microcore.dev/registry-service/pkg/port/inbound/methods"
	methodsa "go.microcore.dev/registry-sdk/grpc/interceptor/methods"
)

type Options struct {
	Service methodss.Methods
}

func Init(opts *Options) (methodsa.Methods, error) {
	wire.Build(
		newMethods,
	)
	return nil, nil
}

func newMethods(
	opts *Options,
) (methodsa.Methods, error) {
	i, err := NewMethods(
		&Config{
			Service: opts.Service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("new interceptor methods: %w", err)
	}

	return i, nil
}
