package compose

import (
	"fmt"
	"reflect"

	"go.temporal.io/sdk/workflow"
)

// GraphBranch represents a conditional branch in the temporal graph
type GraphBranch struct {
	condition func(ctx workflow.Context, input any) (string, error)
	endNodes  map[string]bool
	inputType reflect.Type
	*genericHelper
	idx        int
	noDataFlow bool
}

// GraphBranchCondition is the condition type for the branch.
type GraphBranchCondition[T any] func(ctx workflow.Context, in T) (endNode string, err error)

// GraphMultiBranchCondition is the condition type for the multi choice branch.
type GraphMultiBranchCondition[T any] func(ctx workflow.Context, in T) (endNode map[string]bool, err error)

// newGraphBranch creates a new GraphBranch from a condition function and end nodes
func newGraphBranch[T any](condition func(ctx workflow.Context, input any) (string, error), endNodes map[string]bool) *GraphBranch {
	return &GraphBranch{
		condition: condition,
		endNodes:  endNodes,
		inputType: reflect.TypeOf((*T)(nil)).Elem(),
		genericHelper: newGenericHelper[T, T](),
		noDataFlow: false,
	}
}

// NewGraphBranch creates a new graph branch following eino's pattern.
// It is used to determine the next node based on the condition.
// e.g.
//
//	condition := func(ctx workflow.Context, in string) (string, error) {
//		// logic to determine the next node
//		return "next_node_key", nil
//	}
//	endNodes := map[string]bool{"path01": true, "path02": true}
//	branch := compose.NewGraphBranch(condition, endNodes)
//
//	graph.AddBranch("key_of_node_before_branch", branch)
func NewGraphBranch[T any](condition GraphBranchCondition[T], endNodes map[string]bool) *GraphBranch {
	return NewGraphMultiBranch(func(ctx workflow.Context, in T) (endNode map[string]bool, err error) {
		ret, err := condition(ctx, in)
		if err != nil {
			return nil, err
		}
		return map[string]bool{ret: true}, nil
	}, endNodes)
}

// NewGraphMultiBranch creates a new graph branch that can route to multiple end nodes
// following eino's pattern.
func NewGraphMultiBranch[T any](condition GraphMultiBranchCondition[T], endNodes map[string]bool) *GraphBranch {
	conditionWrapper := func(ctx workflow.Context, input any) (string, error) {
		// Context is already workflow.Context

		// Type check input
		typedInput, ok := input.(T)
		if !ok {
			return "", fmt.Errorf("expected input type %T, got %T", *new(T), input)
		}

		// Call the condition function
		ends, err := condition(ctx, typedInput)
		if err != nil {
			return "", err
		}

		// For single branch, return the first valid end node
		for end := range ends {
			if !endNodes[end] {
				return "", fmt.Errorf("branch invocation returns unintended end node: %s", end)
			}
			return end, nil // Return first valid node for single branch
		}

		return "", fmt.Errorf("no valid end node returned from branch condition")
	}

	return newGraphBranch[T](conditionWrapper, endNodes)
}