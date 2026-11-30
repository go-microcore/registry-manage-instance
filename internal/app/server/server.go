// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package server

import (
	"context"
	"log/slog"

	registryservicemanagev1 "go.microcore.dev/registry-manage-contract/gen/microcore/registry/service/manage/v1"
	registryclientworker "go.microcore.dev/registry-sdk/client/worker"
	methodsprojection "go.microcore.dev/registry-service/pkg/port/outbound/methods/projection"
	methodsreconciler "go.microcore.dev/registry-service/pkg/port/outbound/methods/reconciler"
	methodssync "go.microcore.dev/registry-service/pkg/port/outbound/methods/sync"
	"go.microcore.dev/runtime/shutdown"
	grpcserver "go.microcore.dev/runtime/transport/grpc/server"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type (
	// Server represents a server application.
	Server struct {
		Config    *Config
		Options   *Options
		Logger    *slog.Logger
		Registry  *Registry
		Transport *Transport
		Methods   *Methods
	}

	// Registry wraps registry.
	Registry struct {
		Worker registryclientworker.Worker
	}

	// Transport wraps transport.
	Transport struct {
		GRPC *GRPCTransport
	}

	// GRPCTransport wraps GRPC transport.
	GRPCTransport struct {
		ServerManager grpcserver.Manager
		HealthServer  *health.Server
		Handler       *GRPCTransportHandler
	}

	// GRPCTransportHandler wraps GRPC handlers.
	GRPCTransportHandler struct {
		Services  registryservicemanagev1.ServicesServiceServer
		Actions   registryservicemanagev1.ActionsServiceServer
		Instances registryservicemanagev1.InstancesServiceServer
		Methods   registryservicemanagev1.MethodsServiceServer
	}

	// Methods wraps methods components.
	Methods struct {
		Projection methodsprojection.Projection
		Reconciler methodsreconciler.Reconciler
		Sync       methodssync.Sync
	}

	// Options defines server primary options.
	Options struct {
		Name    string
		Version string
	}
)

// Run executes the server application.
func (s *Server) Run(ctx context.Context) error {
	// Run the registry instance worker.
	// It registers the service instance with the Registry Service, maintains its heartbeat,
	// and automatically re-registers the instance if the Registry Service no longer has it.
	s.Registry.Worker.Run(ctx)

	// Rebuild methods projection
	s.Methods.Reconciler.Run(ctx, s.Methods.Projection.Build)
	s.Methods.Sync.SubMethodsUpdate(ctx, s.Methods.Projection.Build)

	// Setup grpc routing
	s.SetupGRPCRouting()

	// Up grpc server
	go s.Transport.GRPC.ServerManager.Up()

	// Set serving health status
	s.Transport.GRPC.HealthServer.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_SERVING,
	)

	// Wait graceful shutdown
	code := shutdown.Wait()

	// Set not serving health status
	s.Transport.GRPC.HealthServer.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_NOT_SERVING,
	)

	return shutdown.NewExitReason(code)
}

// SetupGRPCRouting registers all GRPC handlers for the server.
func (s *Server) SetupGRPCRouting() {
	// Services service
	registryservicemanagev1.RegisterServicesServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Services,
	)

	// Actions service
	registryservicemanagev1.RegisterActionsServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Actions,
	)

	// Instances service
	registryservicemanagev1.RegisterInstancesServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Instances,
	)

	// Methods service
	registryservicemanagev1.RegisterMethodsServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Methods,
	)
}
