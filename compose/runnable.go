package compose

import (
	"reflect"
)

import (
	"go.temporal.io/sdk/workflow"
)


type Runnable[I, O any] interface {
	Invoke(ctx workflow.Context, input I) (output O, err error)
}

// Invoke is the type of the invokable lambda function for temporal activities
type Invoke[I, O any] func(ctx workflow.Context, input I) (output O, err error)

type invoke func(ctx workflow.Context, input any) (output any, err error)

type composableRunnable struct {
	i invoke

	input any
	opt  workflow.ActivityOptions

	inputType  reflect.Type
	outputType reflect.Type
	optionType reflect.Type

	*genericHelper

	meta *executorMeta

	// only available when in Graph node
	// if composableRunnable not in Graph node, this field would be nil
	nodeInfo *nodeInfo
	
	activity any
}

// runnablePacker packs typed functions into a composable runnable
type runnablePacker[I, O any] struct {
	i Invoke[I, O]
}


// Invoke executes the activity
func (rp *runnablePacker[I, O]) Invoke(ctx workflow.Context, input I) (output O, err error) {
	return rp.i(ctx, input)
}

// newRunnablePacker creates a new runnable packer for temporal activities
func newRunnablePacker[I, O any](i Invoke[I, O]) *runnablePacker[I, O] {
	r := &runnablePacker[I, O]{}
	r.i = i
	return r
}

// toGenericRunnable converts a composable runnable to a typed runnable packer
func toGenericRunnable[I, O any](cr *composableRunnable) (*runnablePacker[I, O], error) {
	i := func(ctx workflow.Context, input I) (output O, err error) {
		out, err := cr.i(ctx, input)
		if err != nil {
			var zero O
			return zero, err
		}

		return out.(O), nil
	}

	r := newRunnablePacker(i)
	return r, nil
}