package transport

import (
	"encoding/json"
	"errors"
	"io/fs"

	contracts "github.com/Herrscherd/herrscher-contracts"
)

const (
	wireErrorKindBudget   = "budget"
	wireErrorKindNotExist = "not_exist"
)

type wireError struct {
	Kind string          `json:"kind"`
	Data json.RawMessage `json:"data,omitempty"`
}

func encodeWireError(err error) []byte {
	if payload := encodeBudgetError(err); payload != nil {
		return payload
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	payload, marshalErr := Marshal(wireError{Kind: wireErrorKindNotExist})
	if marshalErr != nil {
		return nil
	}
	return payload
}

func encodeBudgetError(err error) []byte {
	var budget *contracts.BudgetError
	if !errors.As(err, &budget) {
		return nil
	}
	data, marshalErr := Marshal(budget)
	if marshalErr != nil {
		return nil
	}
	payload, marshalErr := Marshal(wireError{Kind: wireErrorKindBudget, Data: data})
	if marshalErr != nil {
		return nil
	}
	return payload
}

func decodeWireError(payload []byte, message string) error {
	if len(payload) == 0 {
		return &remoteError{message: message}
	}
	var wire wireError
	if err := Unmarshal(payload, &wire); err != nil {
		return &remoteError{message: message}
	}
	if wire.Kind == wireErrorKindBudget {
		var budget contracts.BudgetError
		if err := Unmarshal(wire.Data, &budget); err == nil {
			return &budget
		}
	}
	if wire.Kind == wireErrorKindNotExist {
		return &remoteError{message: message, cause: fs.ErrNotExist}
	}
	return &remoteError{message: message}
}
