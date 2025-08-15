package compose

import (
	"fmt"
	"reflect"
)

func newUnexpectedInputTypeErr(expected reflect.Type, got reflect.Type) error {
	return fmt.Errorf("unexpected input type. expected: %v, got: %v", expected, got)
}

// GraphRunError wraps errors that occur during a temporal graph run.
// This mirrors eino's GraphRunError behavior to provide a consistent surface.
type GraphRunError struct{
    err error
}

func (e *GraphRunError) Error() string { return e.err.Error() }
func (e *GraphRunError) Unwrap() error { return e.err }

func newGraphRunError(err error) error {
    if err == nil { return nil }
    return &GraphRunError{err: err}
}

// wrapGraphNodeError annotates an error with the node key and wraps it as GraphRunError.
func wrapGraphNodeError(nodeKey string, err error) error {
    if err == nil { return nil }
    return newGraphRunError(fmt.Errorf("graph node[%s] run error: %w", nodeKey, err))
}
