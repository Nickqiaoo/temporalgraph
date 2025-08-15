package compose

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

// Mock activities for testing
func MockProcessActivity(ctx context.Context, input string) (string, error) {
	return "processed_" + input, nil
}

func MockValidateActivity(ctx context.Context, input string) (string, error) {
	return "validated_" + input, nil
}

func MockTransformActivity(ctx context.Context, input string) (string, error) {
	return "transformed_" + input, nil
}

func MockProcessAActivity(ctx context.Context, input string) (string, error) {
	return "A_" + input, nil
}

func MockProcessBActivity(ctx context.Context, input string) (string, error) {
	return "B_" + input, nil
}

func MockMergeActivity(ctx context.Context, inputs map[string]any) (string, error) {
	result := "merged"
	for _, v := range inputs {
		if str, ok := v.(string); ok {
			result += "_" + str
		}
	}
	return result, nil
}

// Test workflow for sequential DAG
func SequentialDAGWorkflow(ctx workflow.Context, input string) (string, error) {
	// Create the DAG with typed input/output
	g := NewGraph[string, string]()

	// Add activity nodes with workflow.ActivityOptions
	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
	}

	err := g.AddNode("process", MockProcessActivity, input, activityOptions)
	if err != nil {
		return "", err
	}

	err = g.AddNode("validate", MockValidateActivity, input, activityOptions)
	if err != nil {
		return "", err
	}

	err = g.AddNode("transform", MockTransformActivity, input, activityOptions)
	if err != nil {
		return "", err
	}

	// Define the DAG structure
	err = g.AddEdge(START, "process")
	if err != nil {
		return "", err
	}

	err = g.AddEdge("process", "validate")
	if err != nil {
		return "", err
	}

	err = g.AddEdge("validate", "transform")
	if err != nil {
		return "", err
	}

	err = g.AddEdge("transform", END)
	if err != nil {
		return "", err
	}

	// Compile and execute
	runner, err := g.Compile(ctx)
	if err != nil {
		return "", err
	}

	result, err := runner.Invoke(ctx, input)
	if err != nil {
		return "", err
	}

	return result, nil
}

// Test workflow for parallel DAG
func ParallelDAGWorkflow(ctx workflow.Context, input string) (string, error) {
	g := NewGraph[string, string]()

	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
	}

	// Add parallel processing nodes
	err := g.AddNode("processA", MockProcessAActivity, input, activityOptions, WithOutputKey("processA"))
	if err != nil {
		return "", err
	}

	err = g.AddNode("processB", MockProcessBActivity, input, activityOptions, WithOutputKey("processB"))
	if err != nil {
		return "", err
	}

	err = g.AddNode("merge", MockMergeActivity, make(map[string]any), activityOptions)
	if err != nil {
		return "", err
	}

	// Parallel structure: input -> (processA, processB) -> merge -> output
	err = g.AddEdge(START, "processA")
	if err != nil {
		return "", err
	}

	err = g.AddEdge(START, "processB")
	if err != nil {
		return "", err
	}

	err = g.AddEdge("processA", "merge")
	if err != nil {
		return "", err
	}

	err = g.AddEdge("processB", "merge")
	if err != nil {
		return "", err
	}

	err = g.AddEdge("merge", END)
	if err != nil {
		return "", err
	}

	runner, err := g.Compile(ctx)
	if err != nil {
		return "", err
	}

	return runner.Invoke(ctx, input)
}

func Test_SequentialDAGWorkflow(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	// Mock activity implementations
	env.OnActivity(MockProcessActivity, mock.Anything, "test").Return("processed_test", nil)
	env.OnActivity(MockValidateActivity, mock.Anything, mock.Anything).Return("validated_processed_test", nil)
	env.OnActivity(MockTransformActivity, mock.Anything, mock.Anything).Return("transformed_validated_processed_test", nil)

	env.ExecuteWorkflow(SequentialDAGWorkflow, "test")

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, "transformed_validated_processed_test", result)
}

func Test_ParallelDAGWorkflow(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	// Mock activity implementations for parallel execution
	env.OnActivity(MockProcessAActivity, mock.Anything, "test").Return("A_test", nil)
	env.OnActivity(MockProcessBActivity, mock.Anything, "test").Return("B_test", nil)
	env.OnActivity(MockMergeActivity, mock.Anything, mock.Anything).Return("merged_A_test_B_test", nil)

	env.ExecuteWorkflow(ParallelDAGWorkflow, "test")

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Contains(t, result, "merged")
	require.Contains(t, result, "A_test")
	require.Contains(t, result, "B_test")
}

func Test_GraphCompilation(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	// Test graph compilation without execution
	testWorkflow := func(ctx workflow.Context) error {
		g := NewGraph[string, string]()

		activityOptions := workflow.ActivityOptions{
			StartToCloseTimeout: time.Minute,
		}

		// Add nodes
		err := g.AddNode("process", MockProcessActivity, "test", activityOptions)
		if err != nil {
			return err
		}

		// Add edges
		err = g.AddEdge(START, "process")
		if err != nil {
			return err
		}

		err = g.AddEdge("process", END)
		if err != nil {
			return err
		}

		// Test compilation
		_, err = g.Compile(ctx)
		return err
	}

	env.OnActivity(MockProcessActivity, mock.Anything, "test").Return("processed_test", nil)
	env.ExecuteWorkflow(testWorkflow)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
}

func Test_GraphValidation(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	// Test invalid graph - no start nodes
	testInvalidWorkflow1 := func(ctx workflow.Context) error {
		g := NewGraph[string, string]()

		activityOptions := workflow.ActivityOptions{
			StartToCloseTimeout: time.Minute,
		}

		err := g.AddNode("process", MockProcessActivity, "test", activityOptions)
		if err != nil {
			return err
		}

		// Try to compile without proper edges (should fail)
		_, err = g.Compile(ctx)
		return err
	}

	env.ExecuteWorkflow(testInvalidWorkflow1)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Contains(t, env.GetWorkflowError().Error(), "start node not set")

	// Test invalid graph - no end nodes
	testInvalidWorkflow2 := func(ctx workflow.Context) error {
		g2 := NewGraph[string, string]()

		activityOptions := workflow.ActivityOptions{
			StartToCloseTimeout: time.Minute,
		}

		err := g2.AddNode("process", MockProcessActivity, "test", activityOptions)
		if err != nil {
			return err
		}

		err = g2.AddEdge(START, "process")
		if err != nil {
			return err
		}

		// Try to compile without end edge (should fail)
		_, err = g2.Compile(ctx)
		return err
	}

	env2 := testSuite.NewTestWorkflowEnvironment()
	env2.ExecuteWorkflow(testInvalidWorkflow2)
	require.True(t, env2.IsWorkflowCompleted())
	require.Error(t, env2.GetWorkflowError())
	require.Contains(t, env2.GetWorkflowError().Error(), "end node not set")
}

func Test_GraphNodeDuplication(t *testing.T) {
	g := NewGraph[string, string]()

	activityOptions := workflow.ActivityOptions{}

	// Add a node
	err := g.AddNode("process", MockProcessActivity, "test", activityOptions)
	require.NoError(t, err)

	// Try to add the same node again (should fail)
	err = g.AddNode("process", MockProcessActivity, "test", activityOptions)
	require.Error(t, err)
	require.Contains(t, err.Error(), "already present")
}

// Restored: reserved node names test
func Test_GraphReservedNodeNames(t *testing.T) {
	g := NewGraph[string, string]()

	activityOptions := workflow.ActivityOptions{}

	// Try to add nodes with reserved names (should fail)
	err := g.AddNode(START, MockProcessActivity, "test", activityOptions)
	require.Error(t, err)
	require.Contains(t, err.Error(), "reserved")

	err = g.AddNode(END, MockProcessActivity, "test", activityOptions)
	require.Error(t, err)
	require.Contains(t, err.Error(), "reserved")
}