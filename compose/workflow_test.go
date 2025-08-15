package compose

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

// dummy temporal activity used only for type extraction during compile
func echoActivity(ctx context.Context, in string) (string, error) { return in, nil }

// Activity functions used in workflows and tests
var (
	// Converts string input to StructB with fixed Field2
	StringToStructBActivity = func(ctx context.Context, input string) (*StructB, error) {
		return &StructB{Field1: input, Field2: 33}, nil
	}
	
	// Converts any input to StructC with string representation
	AnyToStructCActivity = func(ctx context.Context, in any) (*StructC, error) {
		return &StructC{Field1: fmt.Sprintf("%d", in)}, nil
	}
	
	// Processes StructE by adding prefixes
	ProcessStructEActivity = func(ctx context.Context, in *StructE) (*StructE, error) {
		if len(in.Field1) > 0 {
			in.Field1 = "E:" + in.Field1
		}
		if len(in.Field2) > 0 {
			in.Field2 = "E:" + in.Field2
		}
		if len(in.Field3) > 0 {
			in.Field3 = append(in.Field3, "Pre:test")
		}
		return in, nil
	}
	
	// Converts StructF to formatted string
	StructFToStringActivity = func(ctx context.Context, in *StructF) (string, error) {
		return fmt.Sprintf("%v_%v_%v_%v_%v", in.Field1, in.Field2, in.Field3, in.B, in.StateTemp), nil
	}
	
	// Identity function for map[string]any
	MapIdentityActivity = func(ctx context.Context, in map[string]any) (map[string]any, error) {
		return in, nil
	}
	
	// Identity function for StructA2
	StructA2IdentityActivity = func(ctx context.Context, in *StructA2) (*StructA2, error) {
		return in, nil
	}
	
	// String concatenation activity
	StringConcatActivity = func(ctx context.Context, in string) (string, error) {
		return in + "_" + in, nil
	}
)

// Workflow: simple start->end field mapping executed under Temporal test env
func SimpleMappingWorkflow(ctx workflow.Context, input string) (map[string]any, error) {
	wf := NewWorkflow[string, map[string]any]()
	wf.End().AddInput(START, ToField("k"))
	r, err := wf.Compile(ctx)
	if err != nil { return nil, err }
	return r.Invoke(ctx, input)
}

// Workflow: START -> act(MockProcessActivity) -> END
func ActivityChainWorkflow(ctx workflow.Context, input string) (string, error) {
	wf := NewWorkflow[string, string]()
	ao := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}
	wf.AddNode("act", MockProcessActivity, input, ao).AddInput(START)
	wf.End().AddInput("act")
	r, err := wf.Compile(ctx)
	if err != nil { return "", err }
	return r.Invoke(ctx, input)
}

// Complex workflow test - adapted from eino TestWorkflow
func ComplexWorkflowExample(ctx workflow.Context, input *StructA) (*StructEnd, error) {
	ao := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}
	
	// Create subgraph
	subGraph := NewGraph[string, *StructB]()
	_ = subGraph.AddNode(
		"1",
		StringToStructBActivity,
		nil,
		ao,
	)
	_ = subGraph.AddEdge(START, "1")
	_ = subGraph.AddEdge("1", END)

	w := NewWorkflow[*StructA, *StructEnd]()

	w.AddGraphNode("B", subGraph).AddInput(START, FromField("Field1"))
	
	w.AddNode(
		"C",
		AnyToStructCActivity,
		nil,
		ao,
	).AddInput(START, FromField("Field2"))

	w.AddNode(
		"E",
		ProcessStructEActivity,
		nil,
		ao,
	).
		AddInput("B", MapFields("Field1", "Field1")).
		AddInput("C", MapFields("Field1", "Field2"))

	w.AddNode(
		"F",
		StructFToStringActivity,
		nil,
		ao,
	).
		AddInput("B", MapFields("Field2", "B")).
		AddInput("E",
			MapFields("Field1", "Field1"),
			MapFields("Field2", "Field2"),
		)

	w.End().AddInput("F", ToField("Field1"))

	compiled, err := w.Compile(ctx)
	if err != nil {
		return nil, err
	}

	return compiled.Invoke(ctx, input)
}

// Workflow for testing field mappings
func FieldMappingWorkflow(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	wf := NewWorkflow[map[string]any, map[string]any]()
	ao := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}
	
	wf.AddNode("lambda1", MapIdentityActivity, nil, ao).AddInput(START, MapFields("map_key", "lambda1_key"))
	
	wf.AddNode("lambda2", StructA2IdentityActivity, nil, ao).AddInput(START, MapFields("map_key", "F1"))
	
	wf.End().AddInput("lambda1", MapFields("lambda1_key", "end_lambda1"))
	wf.End().AddInput("lambda2", MapFields("F1", "end_lambda2"))
	
	r, err := wf.Compile(ctx)
	if err != nil {
		return nil, err
	}
	return r.Invoke(ctx, input)
}

// Workflow for testing branches
func BranchGraphWorkflow(ctx workflow.Context, input string) (map[string]any, error) {
	wf := NewWorkflow[string, map[string]any]()
	ao := workflow.ActivityOptions{StartToCloseTimeout: time.Minute}
	
	wf.AddNode("1", StringConcatActivity, nil, ao).AddInputWithOptions(START, nil, WithNoDirectDependency())

	wf.AddNode("branch_1", MapIdentityActivity, nil, ao).AddInput(START, ToField(START))

	branch := NewGraphBranch(func(ctx workflow.Context, in map[string]any) (string, error) {
		if in[START] == "hello" {
			return "1", nil
		}
		return END, nil
	}, map[string]bool{
		"1": true,
		END: true,
	})
	wf.AddBranch("branch_1", branch)
	wf.End().AddInput("1", ToField("1")).AddInputWithOptions(START, []*FieldMapping{ToField(START)}, WithNoDirectDependency())
	
	r, err := wf.Compile(ctx)
	if err != nil {
		return nil, err
	}
	return r.Invoke(ctx, input)
}

// Test data structures
type StructA struct {
	Field1 string
	Field2 int
	Field3 []any
}

type StructB struct {
	Field1 string
	Field2 int
}

type StructC struct {
	Field1 string
}

type StructE struct {
	Field1 string
	Field2 string
	Field3 []any
}

type StructF struct {
	Field1    string
	Field2    string
	Field3    []any
	B         int
	StateTemp string
}

type StructEnd struct {
	Field1 string
}

type StructA2 struct {
	F1 any
}

func TestWorkflowCompile_SimpleActivity(t *testing.T) {
	wf := NewWorkflow[string, string]()

	// Add one activity node and wire START -> A -> END
	wf.AddNode("A", echoActivity, nil, workflow.ActivityOptions{}).AddInput(START)
	wf.End().AddInput("A")

	// Compile should not require a real Temporal worker; ctx is not used at compile time
	_, err := wf.Compile(nil)
	assert.NoError(t, err)
}

func TestWorkflowCompile_FieldMapping_StartToEnd(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	env.ExecuteWorkflow(SimpleMappingWorkflow, "v")
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result map[string]any
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, map[string]any{"k": "v"}, result)
}

func TestWorkflow_Runtime_ActivityChain(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// Mock the activity used in the workflow
	env.OnActivity(MockProcessActivity, mock.Anything, "hi").Return("processed_hi", nil)

	env.ExecuteWorkflow(ActivityChainWorkflow, "hi")
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var out string
	require.NoError(t, env.GetWorkflowResult(&out))
	require.Equal(t, "processed_hi", out)
}

func TestWorkflow_ComplexWorkflow(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	input := &StructA{
		Field1: "1",
		Field2: 2,
		Field3: []any{
			1, "good",
		},
	}

	// Register all activities used in the workflow
	env.RegisterActivity(StringToStructBActivity)
	env.RegisterActivity(AnyToStructCActivity)
	env.RegisterActivity(ProcessStructEActivity)
	env.RegisterActivity(StructFToStringActivity)

	env.ExecuteWorkflow(ComplexWorkflowExample, input)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result *StructEnd
	require.NoError(t, env.GetWorkflowResult(&result))
	// The output should contain the processed data
	require.NotNil(t, result)
	require.NotEmpty(t, result.Field1)
}

func TestWorkflowWithMap(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// Register activities
	env.RegisterActivity(MapIdentityActivity)
	env.RegisterActivity(StructA2IdentityActivity)

	env.ExecuteWorkflow(FieldMappingWorkflow, map[string]any{"map_key": "value"})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result map[string]any
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, map[string]any{"end_lambda1": "value", "end_lambda2": "value"}, result)
}

func TestWorkflowCompile_FieldMapping_InvalidToStructInt(t *testing.T) {
	// Attempt mapping into an int field in struct should fail at compile-time validation
	type out struct{ N int }
	wf := NewWorkflow[string, *out]()
	wf.End().AddInput(START, ToFieldPath(FieldPath{"N", "X"}))
	_, err := wf.Compile(nil)
	assert.Error(t, err)
}

func TestWorkflowCompile_BranchWiringOnly(t *testing.T) {
	// Create a branch from START to either A or END, but skip data flow (control-only)
	wf := NewWorkflow[string, string]()
	wf.AddNode("A", echoActivity, nil, workflow.ActivityOptions{}).AddInput(START)

	br := NewGraphBranch(func(ctx workflow.Context, in string) (string, error) {
		return "A", nil
	}, map[string]bool{"A": true, END: true})

	wf.AddBranch(START, br)
	wf.End().AddInput("A")

	_, err := wf.Compile(nil)
	assert.NoError(t, err)
}

func TestWorkflow_Branch_Execution(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// Register activities
	env.RegisterActivity(StringConcatActivity)
	env.RegisterActivity(MapIdentityActivity)

	env.ExecuteWorkflow(BranchGraphWorkflow, "hello")
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result map[string]any
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, map[string]any{
		"1":   "hello_hello",
		START: "hello",
	}, result)
}

func TestWorkflow_Branch_Execution_NoMatch(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// Register activities
	env.RegisterActivity(StringConcatActivity)
	env.RegisterActivity(MapIdentityActivity)

	env.ExecuteWorkflow(BranchGraphWorkflow, "world")
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result map[string]any
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, map[string]any{
		START: "world",
	}, result)
}

// Test compilation errors
func TestWorkflowCompile_Errors(t *testing.T) {
	t.Run("compile without add end", func(t *testing.T) {
		w := NewWorkflow[string, string]()
		w.AddNode("1", echoActivity, nil, workflow.ActivityOptions{}).AddInput(START)
		_, err := w.Compile(nil)
		assert.ErrorContains(t, err, "end node not set")
	})

	t.Run("duplicate node key", func(t *testing.T) {
		w := NewWorkflow[string, string]()
		w.AddNode("1", echoActivity, nil, workflow.ActivityOptions{}).AddInput(START)
		w.AddNode("1", echoActivity, nil, workflow.ActivityOptions{}).AddInput("1")
		w.End().AddInput("1")
		_, err := w.Compile(nil)
		assert.ErrorContains(t, err, "already present")
	})

	t.Run("from non-existing node", func(t *testing.T) {
		w := NewWorkflow[string, string]()
		w.AddNode("1", echoActivity, nil, workflow.ActivityOptions{}).AddInput(START)
		w.End().AddInput("2")
		_, err := w.Compile(nil)
		assert.ErrorContains(t, err, "edge start node '2' needs to be added to graph first")
	})

	t.Run("map from non existing field in predecessor", func(t *testing.T) {
		type Message struct{ Content string }
		w := NewWorkflow[*Message, string]()
		w.AddNode("tools_node", func(ctx context.Context, in string) (string, error) {
			return in, nil
		}, nil, workflow.ActivityOptions{}).AddInput(START, FromField("non_exist"))
		w.End().AddInput("tools_node")
		_, err := w.Compile(nil)
		assert.ErrorContains(t, err, "has no field[non_exist]")
	})

	t.Run("map to not exported field in successor", func(t *testing.T) {
		type FieldMapping struct{ to string }
		w := NewWorkflow[string, *FieldMapping]()
		w.AddNode("1", func(ctx context.Context, input string) (output string, err error) {
			return input, nil
		}, nil, workflow.ActivityOptions{}).AddInput(START)
		w.End().AddInput("1", ToField("to"))
		_, err := w.Compile(nil)
		assert.ErrorContains(t, err, "has an unexported field[to]")
	})

	t.Run("map from not exported field in predecessor", func(t *testing.T) {
		type FieldMapping struct{ from string }
		w := NewWorkflow[*FieldMapping, string]()
		w.End().AddInput(START, FromField("from"))
		_, err := w.Compile(nil)
		assert.ErrorContains(t, err, "has an unexported field[from]")
	})
}

