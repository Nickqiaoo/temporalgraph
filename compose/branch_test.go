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

// Identity activity used as a decision predecessor
func mockIdentityActivity(ctx context.Context, in string) (string, error) { return in, nil }

// An activity that returns int, to create type mismatch scenarios
func mockToIntActivity(ctx context.Context, in string) (int, error) { return len(in), nil }

// Branching workflow: START -> decide -> branch{A|B} -> END
func BranchWorkflow(ctx workflow.Context, input string) (string, error) {
	g := NewGraph[string, string]()

	activityOptions := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}

	// decide node just forwards the input
	if err := g.AddNode("decide", mockIdentityActivity, input, activityOptions); err != nil {
		return "", err
	}
	// branch end nodes
	if err := g.AddNode("A", MockProcessAActivity, input, activityOptions); err != nil {
		return "", err
	}
	if err := g.AddNode("B", MockProcessBActivity, input, activityOptions); err != nil {
		return "", err
	}

	// wire
	if err := g.AddEdge(START, "decide"); err != nil { return "", err }

	// condition: route based on input value
	condition := func(ctx workflow.Context, in string) (string, error) {
		if in == "goA" {
			return "A", nil
		}
		return "B", nil
	}
	branch := NewGraphBranch(condition, map[string]bool{"A": true, "B": true})
	if err := g.AddBranch("decide", branch); err != nil { return "", err }

	if err := g.AddEdge("A", END); err != nil { return "", err }
	if err := g.AddEdge("B", END); err != nil { return "", err }

	runner, err := g.Compile(ctx)
	if err != nil { return "", err }
	return runner.Invoke(ctx, input)
}

// Workflow that returns unexpected branch end node to trigger runtime error
func BranchWorkflowUnexpected(ctx workflow.Context, input string) (string, error) {
	g := NewGraph[string, string]()
	activityOptions := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}

	if err := g.AddNode("decide", mockIdentityActivity, input, activityOptions); err != nil { return "", err }
	if err := g.AddNode("A", MockProcessAActivity, input, activityOptions); err != nil { return "", err }
	if err := g.AddNode("B", MockProcessBActivity, input, activityOptions); err != nil { return "", err }

	if err := g.AddEdge(START, "decide"); err != nil { return "", err }

	badCondition := func(ctx workflow.Context, in string) (string, error) { return "C", nil }
	branch := NewGraphBranch(badCondition, map[string]bool{"A": true, "B": true})
	if err := g.AddBranch("decide", branch); err != nil { return "", err }

	if err := g.AddEdge("A", END); err != nil { return "", err }
	if err := g.AddEdge("B", END); err != nil { return "", err }

	runner, err := g.Compile(ctx)
	if err != nil { return "", err }
	return runner.Invoke(ctx, input)
}

func Test_Branch_RoutesToA(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// mocks
	env.OnActivity(mockIdentityActivity, mock.Anything, "goA").Return("goA", nil)
	env.OnActivity(MockProcessAActivity, mock.Anything, "goA").Return("A_goA", nil)
	env.OnActivity(MockProcessBActivity, mock.Anything, mock.Anything).Return("B_ignored", nil)

	env.ExecuteWorkflow(BranchWorkflow, "goA")
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, "A_goA", result)
}

func Test_Branch_RoutesToB(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// mocks
	env.OnActivity(mockIdentityActivity, mock.Anything, "goB").Return("goB", nil)
	env.OnActivity(MockProcessBActivity, mock.Anything, "goB").Return("B_goB", nil)
	env.OnActivity(MockProcessAActivity, mock.Anything, mock.Anything).Return("A_ignored", nil)

	env.ExecuteWorkflow(BranchWorkflow, "goB")
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, "B_goB", result)
}

func Test_Branch_UnexpectedEndNode_RuntimeError(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// mocks
	env.OnActivity(mockIdentityActivity, mock.Anything, mock.Anything).Return("whatever", nil)
	env.OnActivity(MockProcessAActivity, mock.Anything, mock.Anything).Return("A_", nil)
	env.OnActivity(MockProcessBActivity, mock.Anything, mock.Anything).Return("B_", nil)

	env.ExecuteWorkflow(BranchWorkflowUnexpected, "input")
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Contains(t, env.GetWorkflowError().Error(), "unintended end node")
}

func Test_Branch_TypeMismatchAtAdd(t *testing.T) {
	g := NewGraph[string, string]()
	activityOptions := workflow.ActivityOptions{}

	// produce an INT output node
	require.NoError(t, g.AddNode("toInt", mockToIntActivity, "in", activityOptions))
	// prepare branch expecting STRING input
	branch := NewGraphBranch(func(ctx workflow.Context, in string) (string, error) { return "X", nil }, map[string]bool{"X": true})

	// wire START -> toInt, then attempt to add branch on toInt with mismatched type
	require.NoError(t, g.AddEdge(START, "toInt"))
	err := g.AddBranch("toInt", branch)
	require.Error(t, err)
	require.Contains(t, err.Error(), "mismatched")
}
