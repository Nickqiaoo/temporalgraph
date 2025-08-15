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

// Workflow: parent graph with a simple subgraph node
func SubGraphBasicWorkflow(ctx workflow.Context, input string) (string, error) {
	// build subgraph: START -> inner -> END
	sg := NewGraph[string, string]()
	ac := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}
	if err := sg.AddNode("inner", MockValidateActivity, input, ac); err != nil { return "", err }
	if err := sg.AddEdge(START, "inner"); err != nil { return "", err }
	if err := sg.AddEdge("inner", END); err != nil { return "", err }

	// parent: START -> sub -> END
	pg := NewGraph[string, string]()
	if err := pg.AddGraphNode("sub", sg); err != nil { return "", err }
	if err := pg.AddEdge(START, "sub"); err != nil { return "", err }
	if err := pg.AddEdge("sub", END); err != nil { return "", err }

	r, err := pg.Compile(ctx)
	if err != nil { return "", err }
	return r.Invoke(ctx, input)
}

// Workflow: parent graph demonstrates WithInputKey/WithOutputKey on a subgraph node
func SubGraphWithKeysWorkflow(ctx workflow.Context, input string) (string, error) {
	// subgraph: START -> inner -> END
	sg := NewGraph[string, string]()
	ac := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}
	if err := sg.AddNode("inner", MockValidateActivity, input, ac); err != nil { return "", err }
	if err := sg.AddEdge(START, "inner"); err != nil { return "", err }
	if err := sg.AddEdge("inner", END); err != nil { return "", err }

	// parent graph
	pg := NewGraph[string, string]()
	// producer wraps output into map under key "inner"
	if err := pg.AddNode("producer", MockProcessActivity, input, ac, WithOutputKey("inner")); err != nil { return "", err }
	// subgraph node consumes key "inner" and wraps its output with key "outer"
	if err := pg.AddGraphNode("sub", sg, WithInputKey("inner"), WithOutputKey("outer")); err != nil { return "", err }
	// merge takes map[string]any
	if err := pg.AddNode("merge", MockMergeActivity, make(map[string]any), ac); err != nil { return "", err }

	if err := pg.AddEdge(START, "producer"); err != nil { return "", err }
	if err := pg.AddEdge("producer", "sub"); err != nil { return "", err }
	if err := pg.AddEdge("sub", "merge"); err != nil { return "", err }
	if err := pg.AddEdge("merge", END); err != nil { return "", err }

	r, err := pg.Compile(ctx)
	if err != nil { return "", err }
	return r.Invoke(ctx, input)
}

func Test_SubGraph_BasicExecution(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// mock inner activity in subgraph
	env.OnActivity(MockValidateActivity, mock.Anything, "hello").Return("validated_hello", nil)

	env.ExecuteWorkflow(SubGraphBasicWorkflow, "hello")
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, "validated_hello", result)
}

func Test_SubGraph_WithInputOutputKeys(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// mocks
	env.OnActivity(MockProcessActivity, mock.Anything, "foo").Return("processed_foo", nil)
	env.OnActivity(MockValidateActivity, mock.Anything, "processed_foo").Return("validated_processed_foo", nil)
	// merge returns deterministic string regardless of input map order
	env.OnActivity(MockMergeActivity, mock.Anything, mock.Anything).Return("merged_validated_processed_foo", nil)

	env.ExecuteWorkflow(SubGraphWithKeysWorkflow, "foo")
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, "merged_validated_processed_foo", result)
}

func Test_SubGraph_TypeMismatchAtEdge(t *testing.T) {
	// parent expects string IO, subgraph expects int IO -> wiring should fail on AddEdge
	pg := NewGraph[string, string]()
	sg := NewGraph[int, int]()
	ac := workflow.ActivityOptions{}
	// make subgraph valid by adding a dummy node and wiring
	require.NoError(t, sg.AddNode("inner", func(ctx context.Context, in int) (int, error) { return in, nil }, 0, ac))
	require.NoError(t, sg.AddEdge(START, "inner"))
	require.NoError(t, sg.AddEdge("inner", END))

	require.NoError(t, pg.AddGraphNode("sub", sg))
	// wiring START (string) -> sub (int input) should error in type validation
	err := pg.AddEdge(START, "sub")
	require.Error(t, err)
	require.Contains(t, err.Error(), "mismatch")
}
