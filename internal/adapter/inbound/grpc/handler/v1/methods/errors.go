// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package methods

import (
	"go.microcore.dev/runtime/errors"
)

// ErrInvalidActionID indicates that ID is invalid.
var ErrInvalidActionID = errors.New(
	errors.ErrValidation,
	"invalid action id",
	"INVALID_ACTION_ID",
)
