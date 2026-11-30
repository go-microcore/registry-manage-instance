// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package instances

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	registrycommonv1 "go.microcore.dev/registry-contract/gen/microcore/registry/common/v1"
	registryservicemanagev1 "go.microcore.dev/registry-manage-contract/gen/microcore/registry/service/manage/v1"
	"go.microcore.dev/registry-service/pkg/domain"
	"go.microcore.dev/registry-service/pkg/port/inbound/instances"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides instances GRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     instances.Instances
		AuditClient auditclient.Client
	}

	// Adapter handles instances gRPC requests.
	Adapter struct {
		registryservicemanagev1.UnimplementedInstancesServiceServer
		logger      *slog.Logger
		service     instances.Instances
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicemanagev1.InstancesServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateInstance creates a new instance from the request data.
func (a *Adapter) CreateInstance(
	ctx context.Context,
	req *registryservicemanagev1.CreateInstanceRequest,
) (*registryservicemanagev1.CreateInstanceResponse, error) {
	status := domain.InstanceStatus(registrycommonv1.InstanceStatus_name[int32(req.GetStatus())])

	var lastHeartbeat time.Time

	if v := req.GetLastHeartbeat(); v != nil {
		lastHeartbeat = v.AsTime()
	}

	// Create audit metadata
	auditmd := map[string]any{
		"service_id":     req.GetServiceId(),
		"status":         string(status),
		"host":           req.GetHost(),
		"port":           req.GetPort(),
		"last_heartbeat": lastHeartbeat.String(),
	}

	// Parse service id
	sid, err := uuid.Parse(req.GetServiceId())
	if err != nil {
		return nil, ErrInvalidID
	}

	// Create instance
	instance, err := a.service.CreateInstance(
		ctx,
		instances.CreateInstanceData{
			ServiceID:     sid,
			Status:        status,
			Host:          req.GetHost(),
			Port:          req.GetPort(),
			LastHeartbeat: lastHeartbeat,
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

		return nil, fmt.Errorf("create instance: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"id": instance.ID.String(),
			},
		},
	)

	return &registryservicemanagev1.CreateInstanceResponse{
		Instance: a.mapInstance(instance),
	}, nil
}

// UpdateInstance updates an instance by ID.
func (a *Adapter) UpdateInstance(
	ctx context.Context,
	req *registryservicemanagev1.UpdateInstanceRequest,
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

	// Get data
	var data instances.UpdateInstanceData

	if reqdata := req.GetData(); reqdata != nil {
		// Parse service id
		var sid *uuid.UUID

		if reqdata.ServiceId != nil {
			v, err := uuid.Parse(reqdata.GetServiceId())
			if err != nil {
				return nil, fmt.Errorf("parse service id: %w", err)
			}

			sid = &v
		}

		data.ServiceID = sid

		if reqdata.Status != nil {
			data.Status = new(domain.InstanceStatus(registrycommonv1.InstanceStatus_name[int32(reqdata.GetStatus())]))
		}

		if v := reqdata.GetLastHeartbeat(); v != nil {
			data.LastHeartbeat = new(reqdata.GetLastHeartbeat().AsTime())
		}

		if v := reqdata.Host; v != nil {
			data.Host = v
		}

		if v := reqdata.Port; v != nil {
			data.Port = v
		}
	}

	if data.ServiceID != nil {
		auditmd["new_service_id"] = data.ServiceID.String()
	}

	if data.Status != nil {
		auditmd["new_status"] = string(*data.Status)
	}

	if data.LastHeartbeat != nil {
		auditmd["new_Llast_heartbeat"] = (*data.LastHeartbeat).String()
	}

	if data.Host != nil {
		auditmd["new_host"] = *data.Host
	}

	if data.Port != nil {
		auditmd["new_port"] = *data.Port
	}

	// Update instance
	if err := a.service.UpdateInstance(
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

		return nil, fmt.Errorf("update instance: %w", err)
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

// SearchInstances returns instances matching the provided filters.
func (a *Adapter) SearchInstances(
	ctx context.Context,
	req *registryservicemanagev1.SearchInstancesRequest,
) (*registryservicemanagev1.SearchInstancesResponse, error) {
	// Parse id
	id := make([]uuid.UUID, len(req.GetId()))
	for i, s := range req.GetId() {
		v, err := uuid.Parse(s)
		if err != nil {
			return nil, ErrInvalidID
		}

		id[i] = v
	}

	// Parse service id
	sid := make([]uuid.UUID, len(req.GetServiceId()))
	for i, s := range req.GetServiceId() {
		v, err := uuid.Parse(s)
		if err != nil {
			return nil, fmt.Errorf("parse service id: %w", err)
		}

		sid[i] = v
	}

	// Map status filter
	status := make([]domain.InstanceStatus, len(req.GetStatus()))
	for i, s := range req.GetStatus() {
		status[i] = domain.InstanceStatus(registrycommonv1.InstanceStatus_name[int32(s)])
	}

	// Serach instances
	results, err := a.service.SearchInstances(
		ctx,
		instances.SearchInstancesData{
			ID:        id,
			ServiceID: sid,
			Status:    status,
			Host:      req.GetHost(),
			Port:      req.GetPort(),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("search instances: %w", err)
	}

	// Make res
	response := make([]*registrycommonv1.Instance, len(results.Instances))
	for i := range results.Instances {
		response[i] = a.mapInstance(&results.Instances[i])
	}

	return &registryservicemanagev1.SearchInstancesResponse{
		Instances: response,
	}, nil
}

// DeleteInstance deletes an instance by ID.
func (a *Adapter) DeleteInstance(
	ctx context.Context,
	req *registryservicemanagev1.DeleteInstanceRequest,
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

	// Delete instance
	if err := a.service.DeleteInstance(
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

		return nil, fmt.Errorf("delete instance: %w", err)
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

func (a *Adapter) mapInstance(
	instance *domain.Instance,
) *registrycommonv1.Instance {
	return &registrycommonv1.Instance{
		Id: instance.ID.String(),
		Service: &registrycommonv1.Service{
			Id:      instance.Service.ID.String(),
			Name:    instance.Service.Name,
			Version: instance.Service.Version,
			Updated: timestamppb.New(instance.Service.Updated),
			Created: timestamppb.New(instance.Service.Created),
		},
		Status:        registrycommonv1.InstanceStatus(registrycommonv1.InstanceStatus_value[string(instance.Status)]),
		Host:          instance.Host,
		Port:          instance.Port,
		LastHeartbeat: timestamppb.New(instance.LastHeartbeat),
		Updated:       timestamppb.New(instance.Updated),
		Created:       timestamppb.New(instance.Created),
	}
}
