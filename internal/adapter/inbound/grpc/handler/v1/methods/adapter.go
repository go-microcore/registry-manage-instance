// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package methods

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	registrycommonv1 "go.microcore.dev/registry-contract/gen/microcore/registry/common/v1"
	registryservicemanagev1 "go.microcore.dev/registry-manage-contract/gen/microcore/registry/service/manage/v1"
	"go.microcore.dev/registry-service/pkg/domain"
	"go.microcore.dev/registry-service/pkg/port/inbound/methods"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides methods GRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     methods.Methods
		AuditClient auditclient.Client
	}

	// Adapter handles methods gRPC requests.
	Adapter struct {
		registryservicemanagev1.UnimplementedMethodsServiceServer
		logger      *slog.Logger
		service     methods.Methods
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicemanagev1.MethodsServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateMethod creates a new method from the request data.
func (a *Adapter) CreateMethod(
	ctx context.Context,
	req *registryservicemanagev1.CreateMethodRequest,
) (*registryservicemanagev1.CreateMethodResponse, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"action_id": req.GetActionId(),
		"method":    req.GetMethod(),
	}

	// Parse action id
	actionID, err := uuid.Parse(req.GetActionId())
	if err != nil {
		return nil, fmt.Errorf("parse action id: %w", err)
	}

	// Create method
	method, err := a.service.CreateMethod(
		ctx,
		methods.CreateMethodData{
			ActionID: actionID,
			Method:   req.GetMethod(),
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

		return nil, fmt.Errorf("create method: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"action_id": method.Action.ID.String(),
			},
		},
	)

	return &registryservicemanagev1.CreateMethodResponse{
		Method: a.mapMethod(method),
	}, nil
}

// UpdateMethod updates an method by ID.
func (a *Adapter) UpdateMethod(
	ctx context.Context,
	req *registryservicemanagev1.UpdateMethodRequest,
) (*emptypb.Empty, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"action_id": req.GetActionId(),
	}

	// Parse action id
	actionID, err := uuid.Parse(req.GetActionId())
	if err != nil {
		return nil, ErrInvalidActionID
	}

	// Get data
	var data methods.UpdateMethodData
	if d := req.GetData(); d != nil {
		data.Method = d.Method
	}

	if data.Method != nil {
		auditmd["new_method"] = *data.Method
	}

	// Update method
	if err := a.service.UpdateMethod(
		ctx,
		actionID,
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

		return nil, fmt.Errorf("update method: %w", err)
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

// SearchMethods returns methods matching the provided filters.
func (a *Adapter) SearchMethods(
	ctx context.Context,
	req *registryservicemanagev1.SearchMethodsRequest,
) (*registryservicemanagev1.SearchMethodsResponse, error) {
	// Parse action id
	actionID := make([]uuid.UUID, len(req.GetActionId()))
	for i, s := range req.GetActionId() {
		v, err := uuid.Parse(s)
		if err != nil {
			return nil, ErrInvalidActionID
		}

		actionID[i] = v
	}

	// Search methods
	results, err := a.service.SearchMethods(
		ctx,
		methods.SearchMethodsData{
			ActionID: actionID,
			Method:   req.GetMethod(),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("search methods: %w", err)
	}

	// Make res
	response := make([]*registrycommonv1.Method, len(results.Methods))
	for i := range results.Methods {
		response[i] = a.mapMethod(&results.Methods[i])
	}

	return &registryservicemanagev1.SearchMethodsResponse{
		Methods: response,
	}, nil
}

// DeleteMethod deletes an method by ID.
func (a *Adapter) DeleteMethod(
	ctx context.Context,
	req *registryservicemanagev1.DeleteMethodRequest,
) (*emptypb.Empty, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"action_id": req.GetActionId(),
	}

	// Parse action id
	actionID, err := uuid.Parse(req.GetActionId())
	if err != nil {
		return nil, ErrInvalidActionID
	}

	// Delete method
	if err := a.service.DeleteMethod(
		ctx,
		actionID,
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

		return nil, fmt.Errorf("delete method: %w", err)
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

func (a *Adapter) mapMethod(
	method *domain.Method,
) *registrycommonv1.Method {
	return &registrycommonv1.Method{
		Action: &registrycommonv1.Action{
			Id: method.Action.ID.String(),
			Service: &registrycommonv1.Service{
				Id:      method.Action.Service.ID.String(),
				Name:    method.Action.Service.Name,
				Version: method.Action.Service.Version,
				Updated: timestamppb.New(method.Action.Service.Updated),
				Created: timestamppb.New(method.Action.Service.Created),
			},
			Namespace: method.Action.Namespace,
			Resource:  method.Action.Resource,
			Action:    method.Action.Action,
			Updated:   timestamppb.New(method.Action.Updated),
			Created:   timestamppb.New(method.Action.Created),
		},
		Method:  method.Method,
		Updated: timestamppb.New(method.Updated),
		Created: timestamppb.New(method.Created),
	}
}
