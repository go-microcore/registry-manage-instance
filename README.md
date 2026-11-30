# Microcore Registry Manage Instance

[![Build](https://github.com/go-microcore/registry-manage-instance/actions/workflows/release.yaml/badge.svg)](https://github.com/go-microcore/registry-manage-instance/actions/workflows/release.yaml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Docker Pulls](https://img.shields.io/docker/pulls/microcorelab/registry-manage-instance.svg)](https://hub.docker.com/r/microcorelab/registry-manage-instance)

> **⚠️ Release Candidate — Not Production Ready**
>
> This project is currently in Release Candidate (RC) status and is not yet recommended for production use. The core architecture and public APIs are established, but the project is still undergoing production hardening, including further testing, operational validation, and refinement of edge cases. The current release is intended for evaluation, development, experimentation, and early adoption. Production readiness is planned for a future stable release.

Registry Manage Instance provides administrative management of the Microcore Registry. It exposes APIs for creating, updating, searching, and deleting registered services, instances, methods, and actions. It maintains the structured catalog of service metadata and capabilities, including the relationships between services, their instances, and registered methods. Registry Manage provides a dedicated protected API for managing Registry data, with all operations requiring multi-factor authentication.

## Features

- Service management
  - Create and update registered services
  - Search and delete services
- Instance management
  - Create and update service instances
  - Search and delete instances
- Method management
  - Create and update registered service methods
  - Search and delete methods
  - Associate methods with registered actions
- Action management
  - Create and update resource actions
  - Search and delete actions
- Platform integration
  - Maintain a centralized catalog of Microcore services and their capabilities
  - Provide structured Registry metadata for platform components and administrative tools
  - Does not handle service instance registration or runtime service discovery

## Documentation

[https://microcore.dev/services/registry/manage/instance](https://microcore.dev/services/registry/manage/instance)

## License

This project is licensed under the terms of the [MIT License](LICENSE).

Copyright © 2026 Microcore