package helloworld

import (
	"context"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/Nickqiaoo/temporalgraph/compose"
)

// DAGWorkflow builds and runs a simple DAG with two parallel activities that merge into one.
// Structure: START -> (ProcessA, ProcessB) -> Merge -> END
func DAGWorkflow(ctx workflow.Context, input string) (string, error) {
	g := compose.NewGraph[string, string]()

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    time.Second * 100, // 100 * InitialInterval
			MaximumAttempts:    1, // Unlimited
		},
	}

	if err := g.AddNode("processA", ProcessAActivity, input, ao,compose.WithOutputKey("processA")); err != nil {
		return "", err
	}
	if err := g.AddNode("processB", ProcessBActivity, input, ao,compose.WithOutputKey("processB")); err != nil {
		return "", err
	}
	// Merge consumes a map[string]any of upstream results
	if err := g.AddNode("merge", MergeActivity, make(map[string]any), ao); err != nil {
		return "", err
	}

	if err := g.AddEdge(compose.START, "processA"); err != nil { return "", err }
	if err := g.AddEdge(compose.START, "processB"); err != nil { return "", err }
	if err := g.AddEdge("processA", "merge"); err != nil { return "", err }
	if err := g.AddEdge("processB", "merge"); err != nil { return "", err }
	if err := g.AddEdge("merge", compose.END); err != nil { return "", err }

	runner, err := g.Compile(ctx)
	if err != nil {
		return "", err
	}
	return runner.Invoke(ctx, input)
}

// Activities used by the DAG
func ProcessAActivity(ctx context.Context, input string) (string, error) {
	activity.GetLogger(ctx).Info("ProcessA", "input", input)
	return "A_" + input, nil
}

func ProcessBActivity(ctx context.Context, input string) (string, error) {
	activity.GetLogger(ctx).Info("ProcessB", "input", input)
	return "B_" + input, nil
}

func MergeActivity(ctx context.Context, inputs map[string]any) (string, error) {
	activity.GetLogger(ctx).Info("Merge", "inputs", inputs)
	// Build deterministic merged result
	var a, b string
	if v, ok := inputs["processA"].(string); ok { a = v }
	if v, ok := inputs["processB"].(string); ok { b = v }
	return "merged_" + a + "_" + b, nil
}
