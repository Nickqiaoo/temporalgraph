package compose

import (
	"errors"
	"fmt"
)

// Component type definitions extracted from eino
type component = string

const (
	ComponentOfUnknown     component = "Unknown"
	ComponentOfGraph       component = "Graph"
	ComponentOfWorkflow    component = "Workflow"
	ComponentOfChain       component = "Chain"
	ComponentOfPassthrough component = "Passthrough"
	ComponentOfToolsNode   component = "ToolsNode"
	ComponentOfLambda      component = "Lambda"
	ComponentOfActivity    component = "TemporalActivity"
	ComponentOfSubGraph    component = "SubGraph"
)

// Error definitions
var ErrGraphCompiled = errors.New("graph has been compiled, cannot be modified")

// Dependency state
type dependencyState uint8

const (
	dependencyStateWaiting dependencyState = iota
	dependencyStateReady
	dependencyStateSkipped
)


// Generic helper struct with complete type handling (without streaming)
type genericHelper struct {
	inputConverter                  handlerPair
	outputConverter                 handlerPair
	inputFieldMappingConverter      handlerPair
	outputFieldMappingConverter     handlerPair
	inputZeroValue, outputZeroValue func() any
}

func newGenericHelper[I, O any]() *genericHelper {
	return &genericHelper{
		inputConverter: handlerPair{
			invoke: defaultValueChecker[I],
		},
		outputConverter: handlerPair{
			invoke: defaultValueChecker[O],
		},
		inputFieldMappingConverter: handlerPair{
			invoke: buildFieldMappingConverter[I](),
		},
		outputFieldMappingConverter: handlerPair{
			invoke: buildFieldMappingConverter[O](),
		},
		inputZeroValue:  zeroValueFromGeneric[I],
		outputZeroValue: zeroValueFromGeneric[O],
	}
}

func (g *genericHelper) forMapInput() *genericHelper {
	return &genericHelper{
		outputConverter:             g.outputConverter,
		outputFieldMappingConverter: g.outputFieldMappingConverter,
		outputZeroValue:             g.outputZeroValue,

		inputConverter: handlerPair{
			invoke: defaultValueChecker[map[string]any],
		},
		inputFieldMappingConverter: handlerPair{
			invoke: buildFieldMappingConverter[map[string]any](),
		},
		inputZeroValue: zeroValueFromGeneric[map[string]any],
	}
}

func (g *genericHelper) forMapOutput() *genericHelper {
	return &genericHelper{
		inputConverter:             g.inputConverter,
		inputFieldMappingConverter: g.inputFieldMappingConverter,
		inputZeroValue:             g.inputZeroValue,

		outputConverter: handlerPair{
			invoke: defaultValueChecker[map[string]any],
		},
		outputFieldMappingConverter: handlerPair{
			invoke: buildFieldMappingConverter[map[string]any](),
		},
		outputZeroValue: zeroValueFromGeneric[map[string]any],
	}
}

func (g *genericHelper) forPredecessorPassthrough() *genericHelper {
	return &genericHelper{
		inputConverter:              g.inputConverter,
		outputConverter:             g.inputConverter,
		inputFieldMappingConverter:  g.inputFieldMappingConverter,
		outputFieldMappingConverter: g.inputFieldMappingConverter,
		inputZeroValue:              g.inputZeroValue,
		outputZeroValue:             g.inputZeroValue,
	}
}

func (g *genericHelper) forSuccessorPassthrough() *genericHelper {
	return &genericHelper{
		inputConverter:              g.outputConverter,
		outputConverter:             g.outputConverter,
		inputFieldMappingConverter:  g.outputFieldMappingConverter,
		outputFieldMappingConverter: g.outputFieldMappingConverter,
		inputZeroValue:              g.outputZeroValue,
		outputZeroValue:             g.outputZeroValue,
	}
}

type valueHandler func(value any) (any, error)

type handlerPair struct {
	invoke valueHandler
}

func defaultValueChecker[T any](v any) (any, error) {
	nValue, ok := v.(T)
	if !ok {
		var t T
		return nil, fmt.Errorf("runtime type check fail, expected type: %T, actual type: %T", t, v)
	}
	return nValue, nil
}

func zeroValueFromGeneric[T any]() any {
	var t T
	return t
}

// Executor meta
type executorMeta struct {
	component component
}
