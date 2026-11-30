// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package instances

import (
	"go.microcore.dev/runtime/errors"
)

// ErrInvalidID indicates that ID is invalid.
var ErrInvalidID = errors.New(
	errors.ErrValidation,
	"invalid id",
	"INVALID_ID",
)
