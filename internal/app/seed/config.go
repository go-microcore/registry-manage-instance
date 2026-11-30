// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package seed

import (
	"go.microcore.dev/runtime/config/env"
	"go.microcore.dev/runtime/shutdown"
)

const (
	// DefaultServiceName is the default name of the seed service.
	DefaultServiceName = "microcore.dev/service/registry/manage/instance/seed"

	// DefaultServiceRoleID is the unique identifier for the system service role.
	DefaultServiceRoleID = "registry-manage-instance"

	// DefaultServiceRoleName is the display name for the system service role.
	DefaultServiceRoleName = "Registry manage service"

	// DefaultServiceRoleDesc provides a detailed description of the system service role.
	DefaultServiceRoleDesc = "A system service role required for the operation of the service.  " +
		"This role includes the minimal set of permissions necessary for the service to function correctly."

	// DefaultServiceTokenName is the unique name for the system service token.
	DefaultServiceTokenName = "registry-manage-instance"

	// DefaultServiceTokenDesc provides a detailed description of the system service token.
	DefaultServiceTokenDesc = "A system token required for the service to operate. This token includes " +
		"the minimal set of permissions necessary for the service to function correctly. It is issued only " +
		"once, cannot be viewed again, and must be kept strictly confidential."

	// Telemetry

	// DefaultTelemetryEnabled is the default value for enabling telemetry.
	DefaultTelemetryEnabled = false

	// DefaultTelemetryServer is the default telemetry server address.
	DefaultTelemetryServer = "localhost:4317"

	// Auth

	// DefaultAuthServiceServer is the default auth service server endpoint.
	DefaultAuthServiceServer = "localhost:8080"
)

type (
	// Config defines the seed configuration.
	Config struct {
		Service   *ConfigService
		Telemetry *TelemetryConfig
		Admin     *ConfigAdmin
		Auth      *ConfigAuth
	}

	// ConfigService contains service configuration.
	ConfigService struct {
		Name      string
		RoleID    string
		RoleName  string
		RoleDesc  string
		TokenName string
		TokenDesc string
	}

	// TelemetryConfig defines the telemetry configuration.
	TelemetryConfig struct {
		Enabled bool
		Server  string
	}

	// ConfigAdmin contains admin configuration.
	ConfigAdmin struct {
		Token string
	}

	// ConfigAuth contains authentication configuration.
	ConfigAuth struct {
		ServiceServer string
	}
)

// NewConfig creates and validates a seed configuration.
//
//nolint:funlen // need ref
func NewConfig() (*Config, error) {
	var err error

	config := &Config{
		Service: &ConfigService{
			Name: env.StrDefault(
				"SERVICE_NAME",
				DefaultServiceName,
			),
			RoleID: env.StrDefault(
				"SERVICE_ROLE_ID",
				DefaultServiceRoleID,
			),
			RoleName: env.StrDefault(
				"SERVICE_ROLE_NAME",
				DefaultServiceRoleName,
			),
			RoleDesc: env.StrDefault(
				"SERVICE_ROLE_DESC",
				DefaultServiceRoleDesc,
			),
			TokenName: env.StrDefault(
				"SERVICE_TOKEN_NAME",
				DefaultServiceTokenName,
			),
			TokenDesc: env.StrDefault(
				"SERVICE_TOKEN_DESC",
				DefaultServiceTokenDesc,
			),
		},
		Telemetry: &TelemetryConfig{
			Enabled: env.BoolDefault(
				"TELEMETRY_ENABLED",
				DefaultTelemetryEnabled,
			),
			Server: env.StrDefault(
				"TELEMETRY_SERVER",
				DefaultTelemetryServer,
			),
		},
		Admin: &ConfigAdmin{
			Token: "",
		},
		Auth: &ConfigAuth{
			ServiceServer: env.StrDefault(
				"AUTH_SERVICE_SERVER",
				DefaultAuthServiceServer,
			),
		},
	}

	// Admin token

	if config.Admin.Token, err = env.Str("ADMIN_TOKEN"); err != nil {
		return nil, newConfigError(err)
	}

	return config, nil
}

// newConfigError wraps a configuration error as a shutdown exit reason.
func newConfigError(err error) error {
	return shutdown.NewExitReason(
		shutdown.ExitConfigError,
		err,
	)
}
