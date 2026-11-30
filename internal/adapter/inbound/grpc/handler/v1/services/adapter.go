// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package services

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	registrycommonv1 "go.microcore.dev/registry-contract/gen/microcore/registry/common/v1"
	registryservicemanagev1 "go.microcore.dev/registry-manage-contract/gen/microcore/registry/service/manage/v1"
	"go.microcore.dev/registry-service/pkg/domain"
	"go.microcore.dev/registry-service/pkg/port/inbound/services"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides services GRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     services.Services
		AuditClient auditclient.Client
	}

	// Adapter handles services gRPC requests.
	Adapter struct {
		registryservicemanagev1.UnimplementedServicesServiceServer
		logger      *slog.Logger
		service     services.Services
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicemanagev1.ServicesServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateService creates a new service from the request data.
func (a *Adapter) CreateService(
	ctx context.Context,
	req *registryservicemanagev1.CreateServiceRequest,
) (*registryservicemanagev1.CreateServiceResponse, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"name":    req.GetName(),
		"version": req.GetVersion(),
	}

	// Create service
	service, err := a.service.CreateService(
		ctx,
		services.CreateServiceData{
			Name:    req.GetName(),
			Version: req.GetVersion(),
		},
	)
	if err != nil {
		a.auditClient.Log(
			ctx,
			&auditclient.WriteData{
				Operation: nil,
				Actor:     nil,
				Metadata:  auditmd,
				Status:    auditclient.StatusError,
				Result: map[string]any{
					"error": err.Error(),
				},
			},
		)

		return nil, fmt.Errorf("create service: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"id": service.ID.String(),
			},
		},
	)

	return &registryservicemanagev1.CreateServiceResponse{
		Service: a.mapService(service),
	}, nil
}

// UpdateService updates a service by ID.
func (a *Adapter) UpdateService(
	ctx context.Context,
	req *registryservicemanagev1.UpdateServiceRequest,
) (*emptypb.Empty, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"id": req.GetId(),
	}

	// Get data
	var data services.UpdateServiceData
	if d := req.GetData(); d != nil {
		data.Name = d.Name
		data.Version = d.Version
	}

	if data.Name != nil {
		auditmd["new_name"] = *data.Name
	}

	if data.Version != nil {
		auditmd["new_version"] = *data.Version
	}

	// Parse id
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return nil, ErrInvalidID
	}

	// Update service
	if err := a.service.UpdateService(
		ctx,
		id,
		data,
	); err != nil {
		a.auditClient.Log(
			ctx,
			&auditclient.WriteData{
				Operation: nil,
				Actor:     nil,
				Metadata:  auditmd,
				Status:    auditclient.StatusError,
				Result: map[string]any{
					"error": err.Error(),
				},
			},
		)

		return nil, fmt.Errorf("update service: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result:    nil,
		},
	)

	return &emptypb.Empty{}, nil
}

// SearchServices returns services matching the provided filters.
func (a *Adapter) SearchServices(
	ctx context.Context,
	req *registryservicemanagev1.SearchServicesRequest,
) (*registryservicemanagev1.SearchServicesResponse, error) {
	// Parse id
	id := make([]uuid.UUID, len(req.GetId()))
	for i, s := range req.GetId() {
		v, err := uuid.Parse(s)
		if err != nil {
			return nil, ErrInvalidID
		}

		id[i] = v
	}

	// Search services
	results, err := a.service.SearchServices(
		ctx,
		services.SearchServicesData{
			ID:      id,
			Name:    req.GetName(),
			Version: req.GetVersion(),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("search services: %w", err)
	}

	// Make res
	response := make([]*registrycommonv1.Service, len(results.Services))
	for i := range results.Services {
		response[i] = a.mapService(&results.Services[i])
	}

	return &registryservicemanagev1.SearchServicesResponse{
		Services: response,
	}, nil
}

// DeleteService deletes a service by ID.
func (a *Adapter) DeleteService(
	ctx context.Context,
	req *registryservicemanagev1.DeleteServiceRequest,
) (*emptypb.Empty, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"id": req.GetId(),
	}

	// Parse id
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return nil, ErrInvalidID
	}

	// Delete service
	if err := a.service.DeleteService(
		ctx,
		id,
	); err != nil {
		a.auditClient.Log(
			ctx,
			&auditclient.WriteData{
				Operation: nil,
				Actor:     nil,
				Metadata:  auditmd,
				Status:    auditclient.StatusError,
				Result: map[string]any{
					"error": err.Error(),
				},
			},
		)

		return nil, fmt.Errorf("delete service: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result:    nil,
		},
	)

	return &emptypb.Empty{}, nil
}

func (a *Adapter) mapService(
	service *domain.Service,
) *registrycommonv1.Service {
	return &registrycommonv1.Service{
		Id:      service.ID.String(),
		Name:    service.Name,
		Version: service.Version,
		Updated: timestamppb.New(service.Updated),
		Created: timestamppb.New(service.Created),
	}
}
