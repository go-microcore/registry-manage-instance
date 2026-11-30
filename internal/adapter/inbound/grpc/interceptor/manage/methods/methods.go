// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package methods

import (
	"context"
	"errors"
	"fmt"
	"strings"

	methodsa "go.microcore.dev/registry-sdk/grpc/interceptor/methods"
	methodss "go.microcore.dev/registry-service/pkg/port/inbound/methods"
)

type (
	// Config provides methods configuration.
	Config struct {
		Service methodss.Methods
	}

	methods struct {
		service methodss.Methods
	}
)

// NewMethods creates a new instance of the methods.
func NewMethods(
	config *Config,
) (methodsa.Methods, error) {
	// Validate
	if config == nil {
		return nil, errors.New("config is nil")
	}

	if config.Service == nil {
		return nil, errors.New("service is nil")
	}

	return &methods{
		service: config.Service,
	}, nil
}

func (p *methods) Resolve(
	ctx context.Context,
	method string,
) (*methodsa.Method, error) {
	// Validate
	if strings.TrimSpace(method) == "" {
		return nil, errors.New("invalid method")
	}

	res, err := p.service.ResolveMethod(
		ctx,
		method,
	)
	if err != nil {
		return nil, fmt.Errorf("resolve method: %w", err)
	}

	if res == nil {
		return nil, nil
	}

	return &methodsa.Method{
		Service:   res.Service,
		Namespace: res.Namespace,
		Resource:  res.Resource,
		Action:    res.Action,
	}, nil
}
