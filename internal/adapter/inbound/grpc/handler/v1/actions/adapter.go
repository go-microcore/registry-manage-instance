// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package actions

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	registrycommonv1 "go.microcore.dev/registry-contract/gen/microcore/registry/common/v1"
	registryservicemanagev1 "go.microcore.dev/registry-manage-contract/gen/microcore/registry/service/manage/v1"
	"go.microcore.dev/registry-service/pkg/domain"
	"go.microcore.dev/registry-service/pkg/port/inbound/actions"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides actions GRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     actions.Actions
		AuditClient auditclient.Client
	}

	// Adapter handles actions gRPC requests.
	Adapter struct {
		registryservicemanagev1.UnimplementedActionsServiceServer
		logger      *slog.Logger
		service     actions.Actions
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicemanagev1.ActionsServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateAction creates a new action from the request data.
func (a *Adapter) CreateAction(
	ctx context.Context,
	req *registryservicemanagev1.CreateActionRequest,
) (*registryservicemanagev1.CreateActionResponse, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"service_id": req.GetServiceId(),
		"namespace":  req.GetNamespace(),
		"resource":   req.GetResource(),
		"action":     req.GetAction(),
	}

	// Parse service id
	sid, err := uuid.Parse(req.GetServiceId())
	if err != nil {
		return nil, fmt.Errorf("parse service id: %w", err)
	}

	// Create action
	action, err := a.service.CreateAction(
		ctx,
		actions.CreateActionData{
			ServiceID: sid,
			Namespace: req.GetNamespace(),
			Resource:  req.GetResource(),
			Action:    req.GetAction(),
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

		return nil, fmt.Errorf("create action: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"id": action.ID.String(),
			},
		},
	)

	return &registryservicemanagev1.CreateActionResponse{
		Action: a.mapAction(action),
	}, nil
}

// UpdateAction updates an action by ID.
func (a *Adapter) UpdateAction(
	ctx context.Context,
	req *registryservicemanagev1.UpdateActionRequest,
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
	var data actions.UpdateActionData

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
		data.Namespace = reqdata.Namespace
		data.Resource = reqdata.Resource
		data.Action = reqdata.Action
	}

	if data.ServiceID != nil {
		auditmd["new_service_id"] = data.ServiceID.String()
	}

	if data.Namespace != nil {
		auditmd["new_namespace"] = *data.Namespace
	}

	if data.Resource != nil {
		auditmd["new_resource"] = *data.Resource
	}

	if data.Action != nil {
		auditmd["new_action"] = *data.Action
	}

	// Update action
	if err := a.service.UpdateAction(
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

		return nil, fmt.Errorf("update action: %w", err)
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

// SearchActions returns actions matching the provided filters.
func (a *Adapter) SearchActions(
	ctx context.Context,
	req *registryservicemanagev1.SearchActionsRequest,
) (*registryservicemanagev1.SearchActionsResponse, error) {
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

	// Search actions
	results, err := a.service.SearchActions(
		ctx,
		actions.SearchActionsData{
			ID:        id,
			ServiceID: sid,
			Namespace: req.GetNamespace(),
			Resource:  req.GetResource(),
			Action:    req.GetAction(),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("search actions: %w", err)
	}

	// Make res
	response := make([]*registrycommonv1.Action, len(results.Actions))
	for i := range results.Actions {
		response[i] = a.mapAction(&results.Actions[i])
	}

	return &registryservicemanagev1.SearchActionsResponse{
		Actions: response,
	}, nil
}

// DeleteAction deletes an action by ID.
func (a *Adapter) DeleteAction(
	ctx context.Context,
	req *registryservicemanagev1.DeleteActionRequest,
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

	// Delete action
	if err := a.service.DeleteAction(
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

		return nil, fmt.Errorf("delete action: %w", err)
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

func (a *Adapter) mapAction(
	action *domain.Action,
) *registrycommonv1.Action {
	return &registrycommonv1.Action{
		Id: action.ID.String(),
		Service: &registrycommonv1.Service{
			Id:      action.Service.ID.String(),
			Name:    action.Service.Name,
			Version: action.Service.Version,
			Updated: timestamppb.New(action.Service.Updated),
			Created: timestamppb.New(action.Service.Created),
		},
		Namespace: action.Namespace,
		Resource:  action.Resource,
		Action:    action.Action,
		Updated:   timestamppb.New(action.Updated),
		Created:   timestamppb.New(action.Created),
	}
}
