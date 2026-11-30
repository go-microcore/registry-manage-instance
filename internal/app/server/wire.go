//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package server

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/IBM/sarama"
	"github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill-nats/v2/pkg/nats"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/google/uuid"
	"github.com/google/wire"
	natsgo "github.com/nats-io/nats.go"
	auditclient "go.microcore.dev/audit-sdk/client"
	authauthorizer "go.microcore.dev/auth-sdk/authorizer"
	authpolicies "go.microcore.dev/auth-sdk/authorizer/policies"
	authroles "go.microcore.dev/auth-sdk/authorizer/roles"
	authgrpcinterceptor "go.microcore.dev/auth-sdk/grpc/interceptor"
	tokensprojectionoa "go.microcore.dev/auth-sdk/tokens/projection"
	tokenscachedistributedoa "go.microcore.dev/auth-service/pkg/adapter/outbound/tokens/cache/distributed/redis"
	tokenscachelocaloa "go.microcore.dev/auth-service/pkg/adapter/outbound/tokens/cache/local/lru"
	tokensvalidatorjwtoa "go.microcore.dev/auth-service/pkg/adapter/outbound/tokens/validator/jwt"
	tokenscachedistributedop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/cache/distributed"
	tokenscachelocalop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/cache/local"
	tokensprojectionop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/projection"
	tokensvalidatorop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/validator"
	registrycommonmanagev1 "go.microcore.dev/registry-manage-contract/gen/microcore/registry/common/manage/v1"
	registryservicemanagev1 "go.microcore.dev/registry-manage-contract/gen/microcore/registry/service/manage/v1"
	actionsgrpcv1a "go.microcore.dev/registry-manage-instance/internal/adapter/inbound/grpc/handler/v1/actions"
	instancesgrpcv1a "go.microcore.dev/registry-manage-instance/internal/adapter/inbound/grpc/handler/v1/instances"
	methodsgrpcv1a "go.microcore.dev/registry-manage-instance/internal/adapter/inbound/grpc/handler/v1/methods"
	servicesgrpcv1a "go.microcore.dev/registry-manage-instance/internal/adapter/inbound/grpc/handler/v1/services"
	interceptormethods "go.microcore.dev/registry-manage-instance/internal/adapter/inbound/grpc/interceptor/manage/methods"
	registryclientworker "go.microcore.dev/registry-sdk/client/worker"
	registrygrpcinterceptor "go.microcore.dev/registry-sdk/grpc/interceptor"
	registrygrpcinterceptormethods "go.microcore.dev/registry-sdk/grpc/interceptor/methods"
	actionsrepopostgresoa "go.microcore.dev/registry-service/pkg/adapter/outbound/actions/repository/postgres"
	instancesrepopostgresoa "go.microcore.dev/registry-service/pkg/adapter/outbound/instances/repository/postgres"
	methodsprojectionoa "go.microcore.dev/registry-service/pkg/adapter/outbound/methods/projection"
	methodsreconcileroa "go.microcore.dev/registry-service/pkg/adapter/outbound/methods/reconciler"
	methodsrepopostgresoa "go.microcore.dev/registry-service/pkg/adapter/outbound/methods/repository/postgres"
	methodssyncoa "go.microcore.dev/registry-service/pkg/adapter/outbound/methods/sync/redis"
	servicesrepopostgresoa "go.microcore.dev/registry-service/pkg/adapter/outbound/services/repository/postgres"
	actionsip "go.microcore.dev/registry-service/pkg/port/inbound/actions"
	instancesip "go.microcore.dev/registry-service/pkg/port/inbound/instances"
	methodsip "go.microcore.dev/registry-service/pkg/port/inbound/methods"
	servicesip "go.microcore.dev/registry-service/pkg/port/inbound/services"
	actionsrepoop "go.microcore.dev/registry-service/pkg/port/outbound/actions/repository"
	instancesrepoop "go.microcore.dev/registry-service/pkg/port/outbound/instances/repository"
	methodsprojectionop "go.microcore.dev/registry-service/pkg/port/outbound/methods/projection"
	methodsreconcilerop "go.microcore.dev/registry-service/pkg/port/outbound/methods/reconciler"
	methodsrepoop "go.microcore.dev/registry-service/pkg/port/outbound/methods/repository"
	methodssyncop "go.microcore.dev/registry-service/pkg/port/outbound/methods/sync"
	servicesrepoop "go.microcore.dev/registry-service/pkg/port/outbound/services/repository"
	actionss "go.microcore.dev/registry-service/pkg/services/actions"
	instancess "go.microcore.dev/registry-service/pkg/services/instances"
	methodss "go.microcore.dev/registry-service/pkg/services/methods"
	servicess "go.microcore.dev/registry-service/pkg/services/services"
	"go.microcore.dev/runtime/db/postgres"
	postgresclient "go.microcore.dev/runtime/db/postgres/client"
	"go.microcore.dev/runtime/db/redis"
	redisclient "go.microcore.dev/runtime/db/redis/client"
	"go.microcore.dev/runtime/log"
	"go.microcore.dev/runtime/messaging"
	kafkapub "go.microcore.dev/runtime/messaging/publisher/kafka"
	natspub "go.microcore.dev/runtime/messaging/publisher/nats"
	redispub "go.microcore.dev/runtime/messaging/publisher/redis"
	kafkasub "go.microcore.dev/runtime/messaging/subscriber/kafka"
	natssub "go.microcore.dev/runtime/messaging/subscriber/nats"
	redissub "go.microcore.dev/runtime/messaging/subscriber/redis"
	"go.microcore.dev/runtime/telemetry"
	grpcclient "go.microcore.dev/runtime/transport/grpc/client"
	grpcclientcore "go.microcore.dev/runtime/transport/grpc/client/core"
	grpcserver "go.microcore.dev/runtime/transport/grpc/server"
	grpcservercore "go.microcore.dev/runtime/transport/grpc/server/core"
	grpcserverlistener "go.microcore.dev/runtime/transport/grpc/server/listener"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type (
	messmanager struct {
		service messaging.Manager
		auth    messaging.Manager
	}
)

const (
	messagingServiceGroup = "registry:manage"
)

func Init(ctx context.Context, opts *Options) (*Server, error) {
	wire.Build(
		NewConfig,
		newLogger,
		newTelemetryManager,
		newRedisManager,
		newPostgresManager,
		newMessagingManager,
		newGRPCServerManager,
		newGRPCHealthServer,
		newRegistryClientWorker,
		newAuditClient,
		// Auth
		newAuthTokensLocalCache,
		newAuthTokensDistributedCache,
		newAuthTokensProjection,
		newAuthTokensValidator,
		newAuthAuthorizerRoles,
		newAuthAuthorizerPolicies,
		newAuthAuthorizer,
		// Registry
		newRegistryInterceptorMethods,
		// Outbound adapter
		newServicesRepositoryOutboundAdapter,
		newActionsRepositoryOutboundAdapter,
		newInstancesRepositoryOutboundAdapter,
		newMethodsRepositoryOutboundAdapter,
		newMethodsProjectionOutboundAdapter,
		newMethodsReconcilerOutboundAdapter,
		newMethodsSyncOutboundAdapter,
		// Service
		newServicesService,
		newActionsService,
		newInstancesService,
		newMethodsService,
		// GRPC handler
		newServicesGRPCHandler,
		newActionsGRPCHandler,
		newInstancesGRPCHandler,
		newMethodsGRPCHandler,
		// GRPC interceptor
		newAuthGRPCInterceptor,
		newRegistryGRPCInterceptor,

		newServer,
	)
	return nil, nil
}

func newLogger(
	cfg *Config,
) *slog.Logger {
	return log.New(cfg.Service.Name)
}

func newTelemetryManager(
	ctx context.Context,
	cfg *Config,
) (telemetry.Manager, error) {
	if cfg.Telemetry.Enabled {
		manager, err := telemetry.NewDefaultInsecureOtlpGrpc(
			ctx,
			cfg.Telemetry.Server,
			cfg.Service.Name,
		)
		if err != nil {
			return nil, fmt.Errorf("init telemetry manager: %w", err)
		}
		return manager, nil
	}
	return nil, nil
}

func newRedisManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
) (redis.Manager, error) {
	manager := redis.New(
		redis.WithClientOptions(
			redisclient.WithAddr(cfg.Redis.Addr),
			redisclient.WithPassword(cfg.Redis.Password),
			redisclient.WithDB(cfg.Redis.DB),
		),
	)
	if cfg.Telemetry.Enabled {
		if err := manager.SetTelemetryManager(telemetryManager); err != nil {
			return nil, fmt.Errorf("init redis manager: set telemetry manager: %w", err)
		}
	}
	return manager, nil
}

func newPostgresManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
) (postgres.Manager, error) {
	manager, err := postgres.New(
		postgres.WithClientOptions(
			postgresclient.WithPostgresDSN(
				fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
					cfg.Postgres.Host,
					cfg.Postgres.Port,
					cfg.Postgres.User,
					cfg.Postgres.Password,
					cfg.Postgres.DB,
					cfg.Postgres.SSL,
				),
			),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("init postgres manager: %w", err)
	}
	if cfg.Telemetry.Enabled {
		if err := manager.SetTelemetryManager(telemetryManager); err != nil {
			return nil, fmt.Errorf("init postgres manager: set telemetry manager: %w", err)
		}
	}
	return manager, nil
}

func newMessagingManager(
	ctx context.Context,
	cfg *Config,
	telemetryManager telemetry.Manager,
) (*messmanager, error) {
	var (
		servicesubscriber message.Subscriber
		authsubscriber    message.Subscriber
		servicepublisher  message.Publisher
		authpublisher     message.Publisher
		err               error
	)

	switch cfg.Messaging.Transport {
	case "_kafka":
		servicesubscriber, err = kafkasub.New(
			messagingServiceGroup,
			kafkasub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka service subscriber: %w", err)
		}

		saramaSubscriberConfig := kafka.DefaultSaramaSubscriberConfig()
		saramaSubscriberConfig.Consumer.Offsets.Initial = sarama.OffsetNewest
		saramaSubscriberConfig.Consumer.Offsets.AutoCommit.Enable = false

		authsubscriber, err = kafkasub.New(
			uuid.NewString(),
			kafkasub.WithBrokers(cfg.Kafka.Brokers),
			kafkasub.WithSaramaConfig(saramaSubscriberConfig),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka auth subscriber: %w", err)
		}

		servicepublisher, err = kafkapub.New(
			kafkapub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka service publisher: %w", err)
		}

		authpublisher, err = kafkapub.New(
			kafkapub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka auth publisher: %w", err)
		}
	case "_nats":
		servicesubscriber, err = natssub.New(
			messagingServiceGroup,
			natssub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats service subscriber: %w", err)
		}

		group := uuid.NewString()

		authsubscriber, err = natssub.New(
			group,
			natssub.WithURL(cfg.Nats.URL),
			natssub.WithJetStream(
				nats.JetStreamConfig{
					Disabled:      false,
					AutoProvision: true,
					SubscribeOptions: []natsgo.SubOpt{
						natsgo.AckExplicit(),
						natsgo.DeliverNew(),
						natsgo.InactiveThreshold(1 * time.Minute),
					},
					AckAsync:      false,
					DurablePrefix: group,
				},
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats auth subscriber: %w", err)
		}

		servicepublisher, err = natspub.New(
			natspub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats service publisher: %w", err)
		}

		authpublisher, err = natspub.New(
			natspub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats auth publisher: %w", err)
		}
	case "redis":
		serviceSubscriberManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		authSubscriberManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		servicePublisherManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		authPublisherManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		if cfg.Telemetry.Enabled {
			if err := serviceSubscriberManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging service subscriber redis manager: set telemetry manager: %w", err)
			}
			if err := authSubscriberManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging auth subscriber redis manager: set telemetry manager: %w", err)
			}
			if err := servicePublisherManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging service publisher redis manager: set telemetry manager: %w", err)
			}
			if err := authPublisherManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging auth publisher redis manager: set telemetry manager: %w", err)
			}
		}

		servicesubscriber, err = redissub.New(
			messagingServiceGroup,
			redissub.WithClient(
				serviceSubscriberManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis service subscriber: %w", err)
		}

		authsubscriber, err = redissub.New(
			uuid.NewString(),
			redissub.WithClient(
				authSubscriberManager.Client(),
			),
			redissub.WithOldestId("$"),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis auth subscriber: %w", err)
		}

		servicepublisher, err = redispub.New(
			redispub.WithClient(
				servicePublisherManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis service publisher: %w", err)
		}

		authpublisher, err = redispub.New(
			redispub.WithClient(
				authPublisherManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis auth publisher: %w", err)
		}
	default:
		return nil, fmt.Errorf("messaging transport not implemented: %s", cfg.Messaging.Transport)
	}

	service, err := messaging.New(
		messaging.WithSubscriber(servicesubscriber),
		messaging.WithPublisher(servicepublisher),
	)
	if err != nil {
		return nil, fmt.Errorf("init messaging service manager: %w", err)
	}

	auth, err := messaging.New(
		messaging.WithSubscriber(authsubscriber),
		messaging.WithPublisher(authpublisher),
	)
	if err != nil {
		return nil, fmt.Errorf("init messaging auth manager: %w", err)
	}

	if cfg.Telemetry.Enabled {
		service.SetTelemetryManager(telemetryManager)
		auth.SetTelemetryManager(telemetryManager)
	}

	return &messmanager{
		service: service,
		auth:    auth,
	}, nil
}

func newGRPCServerManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
	authInterceptor authgrpcinterceptor.Interceptor,
	registryInterceptor registrygrpcinterceptor.Interceptor,
) (grpcserver.Manager, error) {
	manager, err := grpcserver.New(
		grpcserver.WithListenerOptions(
			grpcserverlistener.WithHostname(cfg.GRPCServer.Host),
			grpcserverlistener.WithPort(cfg.GRPCServer.Port),
		),
		grpcserver.WithCoreOptions(
			grpcservercore.WithSharedWriteBuffer(cfg.GRPCServer.SharedWriteBuffer),
			grpcservercore.WithWriteBufferSize(cfg.GRPCServer.WriteBufferSize),
			grpcservercore.WithReadBufferSize(cfg.GRPCServer.ReadBufferSize),
			grpcservercore.WithInitialWindowSize(cfg.GRPCServer.InitialWindowSize),
			grpcservercore.WithInitialConnWindowSize(cfg.GRPCServer.InitialConnWindowSize),
			grpcservercore.WithKeepaliveParams(
				keepalive.ServerParameters{
					MaxConnectionIdle:     cfg.GRPCServer.KeepaliveMaxConnectionIdle,
					MaxConnectionAge:      cfg.GRPCServer.KeepaliveMaxConnectionAge,
					MaxConnectionAgeGrace: cfg.GRPCServer.KeepaliveMaxConnectionAgeGrace,
					Time:                  cfg.GRPCServer.KeepaliveTime,
					Timeout:               cfg.GRPCServer.KeepaliveTimeout,
				},
			),
			grpcservercore.WithKeepaliveEnforcementPolicy(
				keepalive.EnforcementPolicy{
					MinTime:             cfg.GRPCServer.KeepaliveEnforcementPolicyMinTime,
					PermitWithoutStream: cfg.GRPCServer.KeepaliveEnforcementPolicyPermitWithoutStream,
				},
			),
			grpcservercore.WithMaxRecvMsgSize(cfg.GRPCServer.MaxRecvMsgSize),
			grpcservercore.WithMaxSendMsgSize(cfg.GRPCServer.MaxSendMsgSize),
			grpcservercore.WithMaxConcurrentStreams(cfg.GRPCServer.MaxConcurrentStreams),
			grpcservercore.WithChainUnaryInterceptor(
				grpcserver.UnaryRecoveryInterceptor,
				grpcserver.UnaryClientInfoInterceptor,
				grpcserver.UnaryDomainInterceptor(cfg.Service.Name),
				grpcserver.UnaryTelemetryInterceptor(telemetryManager),
				grpcserver.UnaryLoggingInterceptor,
				grpcserver.UnaryErrorsInterceptor,
				registryInterceptor.UnaryHandle,
				authInterceptor.UnaryHandle,
			),
			grpcservercore.WithChainStreamInterceptor(
				grpcserver.StreamRecoveryInterceptor,
				grpcserver.StreamContextInterceptor,
				grpcserver.StreamDomainInterceptor(cfg.Service.Name),
				grpcserver.StreamTelemetryInterceptor(telemetryManager),
				grpcserver.StreamLoggingInterceptor,
				grpcserver.StreamErrorsInterceptor,
				registryInterceptor.StreamHandle,
				authInterceptor.StreamHandle,
			),
			grpcservercore.WithConnectionTimeout(cfg.GRPCServer.ConnectionTimeout),
			grpcservercore.WithMaxHeaderListSize(DefaultGRPCServerMaxHeaderListSize),
			grpcservercore.WithHeaderTableSize(cfg.GRPCServer.HeaderTableSize),
			grpcservercore.WithNumStreamWorkers(cfg.GRPCServer.NumStreamWorkers),
			grpcservercore.WithWaitForHandlers(DefaultGRPCServerWaitForHandlers),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("init grpc server: %w", err)
	}

	// Enable reflection
	if cfg.GRPCServer.Reflection {
		manager.EnableReflection()
	}

	return manager, nil
}

func newGRPCHealthServer(
	grpcServerManager grpcserver.Manager,
) (*health.Server, error) {
	server := health.NewServer()

	healthpb.RegisterHealthServer(
		grpcServerManager.Core(),
		server,
	)

	server.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_NOT_SERVING,
	)

	return server, nil
}

func newRegistryClientWorker(
	cfg *Config,
	opts *Options,
	telemetryManager telemetry.Manager,
) (registryclientworker.Worker, error) {
	// Create client manager
	clientManager, err := grpcclient.New(
		cfg.Registry.Server,
		grpcclient.WithCoreOptions(
			grpcclientcore.WithTransportCredentials(insecure.NewCredentials()),
			grpcclientcore.WithChainUnaryInterceptor(
				grpcclient.UnaryTelemetryInterceptor(telemetryManager),
			),
			grpcclientcore.WithChainStreamInterceptor(
				grpcclient.StreamTelemetryInterceptor(telemetryManager),
			),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("new registry instances grpc client manager: %w", err)
	}

	// Create client worker
	clientWorker, err := registryclientworker.Init(
		&registryclientworker.Options{
			ClientManager: clientManager,
			Token:         cfg.Registry.Token,
			Name:          opts.Name,
			Version:       opts.Version,
			ServiceDescriptors: []protoreflect.FileDescriptor{
				registryservicemanagev1.File_microcore_registry_service_manage_v1_services_proto,
				registryservicemanagev1.File_microcore_registry_service_manage_v1_actions_proto,
				registryservicemanagev1.File_microcore_registry_service_manage_v1_instances_proto,
				registryservicemanagev1.File_microcore_registry_service_manage_v1_methods_proto,
			},
			RoutingDescriptor: registrycommonmanagev1.File_microcore_registry_common_manage_v1_routing_proto,
			Host:              cfg.Registry.Host,
			Port:              cfg.Registry.Port,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init registry client worker: %w", err)
	}

	return clientWorker, nil
}

func newAuditClient(
	cfg *Config,
	messmanager *messmanager,
) (auditclient.Client, error) {
	client, err := auditclient.Init(
		&auditclient.Options{
			MessagingManager: messmanager.service,
			ServiceToken:     cfg.Service.Token,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init audit client %w", err)
	}

	return client, nil
}

// Auth

func newAuthTokensLocalCache(
	redisManager redis.Manager,
) (tokenscachelocalop.Local, error) {
	adapter, err := tokenscachelocaloa.Init(
		&tokenscachelocaloa.Options{},
	)
	if err != nil {
		return nil, fmt.Errorf("init tokens local cache outbound adapter: %w", err)
	}
	return adapter, nil
}

func newAuthTokensDistributedCache(
	redisManager redis.Manager,
) (tokenscachedistributedop.Distributed, error) {
	adapter, err := tokenscachedistributedoa.Init(
		&tokenscachedistributedoa.Options{
			RedisManager: redisManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tokens distributed cache outbound adapter: %w", err)
	}
	return adapter, nil
}

func newAuthTokensProjection(
	ctx context.Context,
	messmanager *messmanager,
) (tokensprojectionop.Projection, error) {
	repository, err := tokensprojectionoa.Init(
		ctx,
		&tokensprojectionoa.Options{
			MessagingManager: messmanager.auth,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth tokens projection: %w", err)
	}
	return repository, nil
}

func newAuthTokensValidator(
	localCache tokenscachelocalop.Local,
	distrCache tokenscachedistributedop.Distributed,
	projection tokensprojectionop.Projection,
) (tokensvalidatorop.Validator, error) {
	adapter, err := tokensvalidatorjwtoa.Init(
		&tokensvalidatorjwtoa.Options{
			LocalCache: localCache,
			DistrCache: distrCache,
			Projection: projection,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tokens validator outbound adapter: %w", err)
	}
	return adapter, nil
}

func newAuthAuthorizerRoles(
	ctx context.Context,
	messmanager *messmanager,
) (authroles.Roles, error) {
	roles, err := authroles.Init(
		ctx,
		&authroles.Options{
			MessagingManager: messmanager.auth,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth authorizer roles: %w", err)
	}
	return roles, nil
}

func newAuthAuthorizerPolicies(
	ctx context.Context,
	messmanager *messmanager,
) (authpolicies.Policies, error) {
	policies, err := authpolicies.Init(
		ctx,
		&authpolicies.Options{
			MessagingManager: messmanager.auth,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth authorizer policies: %w", err)
	}
	return policies, nil
}

func newAuthAuthorizer(
	validator tokensvalidatorop.Validator,
	authroles authroles.Roles,
	authpolicies authpolicies.Policies,
	telemetryManager telemetry.Manager,
) (authauthorizer.Authorizer, error) {
	authorizer, err := authauthorizer.Init(
		&authauthorizer.Options{
			Validator: validator,
			Roles:     authroles,
			Policies:  authpolicies,
			Telemetry: telemetryManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth authorizer: %w", err)
	}

	return authorizer, nil
}

// Registry

func newRegistryInterceptorMethods(
	service methodsip.Methods,
) (registrygrpcinterceptormethods.Methods, error) {
	methods, err := interceptormethods.Init(
		&interceptormethods.Options{
			Service: service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init registry grpc interceptor methods: %w", err)
	}

	return methods, nil
}

// Outbound adapter

func newServicesRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (servicesrepoop.Repository, error) {
	adapter, err := servicesrepopostgresoa.Init(
		&servicesrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init services repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newActionsRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (actionsrepoop.Repository, error) {
	adapter, err := actionsrepopostgresoa.Init(
		&actionsrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init actions repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newInstancesRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (instancesrepoop.Repository, error) {
	adapter, err := instancesrepopostgresoa.Init(
		&instancesrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init instances repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newMethodsRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (methodsrepoop.Repository, error) {
	adapter, err := methodsrepopostgresoa.Init(
		&methodsrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init methods repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newMethodsProjectionOutboundAdapter(
	repository methodsrepoop.Repository,
) (methodsprojectionop.Projection, error) {
	adapter, err := methodsprojectionoa.Init(
		&methodsprojectionoa.Options{
			Repository: repository,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init methods projection outbound adapter: %w", err)
	}
	return adapter, nil
}

func newMethodsReconcilerOutboundAdapter(
	repository methodsrepoop.Repository,
) (methodsreconcilerop.Reconciler, error) {
	adapter, err := methodsreconcileroa.Init()
	if err != nil {
		return nil, fmt.Errorf("init methods reconciler outbound adapter: %w", err)
	}
	return adapter, nil
}

func newMethodsSyncOutboundAdapter(
	redisManager redis.Manager,
) (methodssyncop.Sync, error) {
	adapter, err := methodssyncoa.Init(
		&methodssyncoa.Options{
			RedisManager: redisManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init methods sync outbound adapter: %w", err)
	}
	return adapter, nil
}

// Service

func newServicesService(
	cfg *Config,
	servicesRepository servicesrepoop.Repository,
) (servicesip.Services, error) {
	// Create service
	service, err := servicess.Init(
		&servicess.Options{
			ServicesRepository: servicesRepository,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init services service: %w", err)
	}

	return service, nil
}

func newActionsService(
	cfg *Config,
	actionsRepository actionsrepoop.Repository,
) (actionsip.Actions, error) {
	// Create service
	service, err := actionss.Init(
		&actionss.Options{
			ActionsRepository: actionsRepository,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init actions service: %w", err)
	}

	return service, nil
}

func newInstancesService(
	cfg *Config,
	servicesRepository servicesrepoop.Repository,
	actionsRepository actionsrepoop.Repository,
	instancesRepository instancesrepoop.Repository,
	methodsRepository methodsrepoop.Repository,
	messmanager *messmanager,
) (instancesip.Instances, error) {
	// Create service
	service, err := instancess.Init(
		&instancess.Options{
			ServicesRepository:  servicesRepository,
			ActionsRepository:   actionsRepository,
			InstancesRepository: instancesRepository,
			MethodsRepository:   methodsRepository,
			XDSSync:             nil,
			MessagingManager:    messmanager.service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init instances service: %w", err)
	}

	return service, nil
}

func newMethodsService(
	repository methodsrepoop.Repository,
	projection methodsprojectionop.Projection,
	methodsSync methodssyncop.Sync,
	messmanager *messmanager,
) (methodsip.Methods, error) {
	// Create service
	service, err := methodss.Init(
		&methodss.Options{
			Repository:       repository,
			Projection:       projection,
			MethodsSync:      methodsSync,
			MessagingManager: messmanager.service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init methods service: %w", err)
	}

	return service, nil
}

// GRPC handler

func newServicesGRPCHandler(
	auditClient auditclient.Client,
	service servicesip.Services,
) (registryservicemanagev1.ServicesServiceServer, error) {
	h, err := servicesgrpcv1a.Init(
		&servicesgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init services grpc handler: %w", err)
	}
	return h, nil
}

func newActionsGRPCHandler(
	auditClient auditclient.Client,
	service actionsip.Actions,
) (registryservicemanagev1.ActionsServiceServer, error) {
	h, err := actionsgrpcv1a.Init(
		&actionsgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init actions grpc handler: %w", err)
	}
	return h, nil
}

func newInstancesGRPCHandler(
	auditClient auditclient.Client,
	service instancesip.Instances,
) (registryservicemanagev1.InstancesServiceServer, error) {
	h, err := instancesgrpcv1a.Init(
		&instancesgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init instances grpc handler: %w", err)
	}
	return h, nil
}

func newMethodsGRPCHandler(
	auditClient auditclient.Client,
	service methodsip.Methods,
) (registryservicemanagev1.MethodsServiceServer, error) {
	h, err := methodsgrpcv1a.Init(
		&methodsgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init methods grpc handler: %w", err)
	}
	return h, nil
}

// GRPC interceptor

func newAuthGRPCInterceptor(
	authorizer authauthorizer.Authorizer,
) (authgrpcinterceptor.Interceptor, error) {
	interceptor, err := authgrpcinterceptor.Init(
		&authgrpcinterceptor.Options{
			Authorizer: authorizer,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth grpc interceptor: %w", err)
	}

	return interceptor, nil
}

func newRegistryGRPCInterceptor(
	methods registrygrpcinterceptormethods.Methods,
) (registrygrpcinterceptor.Interceptor, error) {
	interceptor, err := registrygrpcinterceptor.Init(
		&registrygrpcinterceptor.Options{
			Methods: methods,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init registry grpc interceptor: %w", err)
	}

	return interceptor, nil
}

func newServer(
	config *Config,
	opts *Options,
	logger *slog.Logger,
	grpcServerManager grpcserver.Manager,
	grpcHealthServer *health.Server,
	registryWorker registryclientworker.Worker,
	// GRPC handlers
	servicesGRPCHandler registryservicemanagev1.ServicesServiceServer,
	actionsGRPCHandler registryservicemanagev1.ActionsServiceServer,
	instancesGRPCHandler registryservicemanagev1.InstancesServiceServer,
	methodsGRPCHandler registryservicemanagev1.MethodsServiceServer,
	// Methods
	methodsProjection methodsprojectionop.Projection,
	methodsReconciler methodsreconcilerop.Reconciler,
	methodsSync methodssyncop.Sync,
) *Server {
	return &Server{
		Config:  config,
		Options: opts,
		Logger:  logger,
		Registry: &Registry{
			Worker: registryWorker,
		},
		Transport: &Transport{
			GRPC: &GRPCTransport{
				ServerManager: grpcServerManager,
				HealthServer:  grpcHealthServer,
				Handler: &GRPCTransportHandler{
					Services:  servicesGRPCHandler,
					Actions:   actionsGRPCHandler,
					Instances: instancesGRPCHandler,
					Methods:   methodsGRPCHandler,
				},
			},
		},
		Methods: &Methods{
			Projection: methodsProjection,
			Reconciler: methodsReconciler,
			Sync:       methodsSync,
		},
	}
}
