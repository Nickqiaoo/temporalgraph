package compose

import (
	"fmt"
	"reflect"
	"slices"

	"go.temporal.io/sdk/workflow"
)

// Runner executes the compiled temporal graph
type runner struct {
	chanSubscribeTo     map[string]*chanCall
	successors          map[string][]string
	dataPredecessors    map[string][]string
	controlPredecessors map[string][]string
	inputChannels       *chanCall
	options             graphCompileOptions

	inputType  reflect.Type
	outputType reflect.Type
	*genericHelper

	edgeHandlerManager      *edgeHandlerManager
	preNodeHandlerManager   *preNodeHandlerManager
	preBranchHandlerManager *preBranchHandlerManager

	interruptBeforeNodes []string
	interruptAfterNodes  []string
}

// invoke is the public entry used by composable runnable
func (r *runner) invoke(ctx workflow.Context, input any) (any, error) {
	return r.run(ctx, input)
}

// toComposableRunnable converts runner to composable runnable (temporal)
func (r *runner) toComposableRunnable() *composableRunnable {
	cr := &composableRunnable{
		i: func(ctx workflow.Context, input any) (output any, err error) {
			return r.invoke(ctx, input)
		},

		inputType:     r.inputType,
		outputType:    r.outputType,
		genericHelper: r.genericHelper,
		optionType:    nil, // if option type is nil, graph will transmit all options.
	}

	return cr
}

// Run executes the temporal DAG following eino's runner.run logic but using temporal activities
func (r *runner) run(ctx workflow.Context, input any) (any, error) {

	// Initialize temporal channel and task managers (DAG mode)
	cm := r.initTemporalChannelManager()
	tm := r.initTemporalTaskManager()

	// Start with initial tasks from input (following eino's logic)
	nextTasks, result, err := r.calculateNextTasks(ctx, []*Task{{
		nodeKey: START,
		call:    r.inputChannels,
		output:  input,
	}}, cm)

	if err != nil {
		return nil, newGraphRunError(fmt.Errorf("calculate initial tasks fail: %w", err))
	}
	if result != nil {
		return result, nil
	}

	// Main execution loop (mirroring eino's graph_run.go main loop)
	for {
		workflow.Sleep(ctx, 0)
		
		if workflow.GetInfo(ctx).WorkflowExecution.ID == "" {
			return nil, newGraphRunError(fmt.Errorf("invalid workflow context"))
		}

		if len(nextTasks) == 0 {
			return nil, newGraphRunError(fmt.Errorf("no more tasks to execute"))
		}

		// 1. Submit next tasks to temporal activities (parallel execution)
		// 2. Wait for completed tasks using workflow.Select
		// 3. Calculate next tasks based on completion

		err = tm.submitTemporalTasks(ctx, nextTasks)
		if err != nil {
			return nil, newGraphRunError(fmt.Errorf("failed to submit temporal tasks: %w", err))
		}

		completedTasks := tm.waitForCompletion(ctx)
		if len(completedTasks) == 0 {
			return nil, newGraphRunError(fmt.Errorf("no tasks completed"))
		}

		// Handle task errors
		for _, task := range completedTasks {
			if task.err != nil {
				return nil, wrapGraphNodeError(task.nodeKey, task.err)
			}
		}

		nextTasks, result, err = r.calculateNextTasks(ctx, completedTasks, cm)
		if err != nil {
			return nil, newGraphRunError(fmt.Errorf("failed to calculate next tasks: %w", err))
		}

		if result != nil {
			return result, nil
		}
	}
}

// calculateNextTasks determines next activities to execute (following eino's calculateNextTasks)
func (r *runner) calculateNextTasks(ctx workflow.Context, completedTasks []*Task, cm *channelManager) ([]*Task, any, error) {
	// Update channels with completed task results
	writeChannelValues, controls, err := r.resolveCompletedTasks(ctx, completedTasks, cm)
	if err != nil {
		return nil, nil, err
	}

	nodeMap, err := cm.updateAndGet(ctx, writeChannelValues, controls)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to update channels: %w", err)
	}

	var nextTasks []*Task
	if len(nodeMap) > 0 {
		// Check if we've reached the END node
		if v, ok := nodeMap[END]; ok {
			return nil, v, nil
		}

		// Create next batch of tasks for ready nodes
		nextTasks, err = r.createTemporalTasks(nodeMap)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create temporal tasks: %w", err)
		}
	}

	return nextTasks, nil, nil
}

func (r *runner) resolveCompletedTasks(ctx workflow.Context, completedTasks []*Task, cm *channelManager) (map[string]map[string]any, map[string][]string, error) {
	writeChannelValues := make(map[string]map[string]any)
	newDependencies := make(map[string][]string)

	for _, t := range completedTasks {
		// Handle control dependencies
		for _, key := range t.call.controls {
			newDependencies[key] = append(newDependencies[key], t.nodeKey)
		}

		// Create copies of output for distribution (following eino's copyItem logic)
		vs := r.copyItem(t.output, len(t.call.writeTo)+len(t.call.writeToBranches)*2)
		
		// Calculate next nodes based on branches
		nextNodeKeys, err := r.calculateBranch(ctx, t.nodeKey, t.call,
			vs[len(t.call.writeTo)+len(t.call.writeToBranches):], cm)
		if err != nil {
			return nil, nil, fmt.Errorf("calculate next step fail, node: %s, error: %w", t.nodeKey, err)
		}

		// Add branch-determined dependencies
		for _, key := range nextNodeKeys {
			newDependencies[key] = append(newDependencies[key], t.nodeKey)
		}
		
		// Combine with direct write-to nodes
		nextNodeKeys = append(nextNodeKeys, t.call.writeTo...)

		// Distribute outputs to successor nodes
		if len(nextNodeKeys) > 0 {
			toCopyNum := len(nextNodeKeys) - len(t.call.writeTo) - len(t.call.writeToBranches)
			nVs := r.copyItem(vs[len(t.call.writeTo)+len(t.call.writeToBranches)-1], toCopyNum+1)
			vs = append(vs[:len(t.call.writeTo)+len(t.call.writeToBranches)-1], nVs...)

			for i, next := range nextNodeKeys {
				if _, ok := writeChannelValues[next]; !ok {
					writeChannelValues[next] = make(map[string]any)
				}
				writeChannelValues[next][t.nodeKey] = vs[i]
			}
		}
	}

	return writeChannelValues, newDependencies, nil
}

func (r *runner) createTemporalTasks(nodeMap map[string]any) ([]*Task, error) {
	tasks := make([]*Task, 0, len(nodeMap))

	for nodeKey, input := range nodeMap {
		if call, ok := r.chanSubscribeTo[nodeKey]; ok {
			task := &Task{
				nodeKey: nodeKey,
				call:    call,
				input:   input,
			}
			tasks = append(tasks, task)
		}
	}

	return tasks, nil
}

func (r *runner) initTemporalChannelManager() *channelManager {
	// Create channels for all subscribed nodes
	chs := make(map[string]channel)
	for ch := range r.chanSubscribeTo {
		chs[ch] = newTemporalChannel(r.controlPredecessors[ch], r.dataPredecessors[ch], r.chanSubscribeTo[ch].action.inputZeroValue)
	}

	// Create END channel
	chs[END] = newTemporalChannel(r.controlPredecessors[END], r.dataPredecessors[END], r.outputZeroValue)

	// Convert slice maps to set maps for efficient lookup
	dataPredecessors := make(map[string]map[string]struct{})
	for k, vs := range r.dataPredecessors {
		dataPredecessors[k] = make(map[string]struct{})
		for _, v := range vs {
			dataPredecessors[k][v] = struct{}{}
		}
	}
	controlPredecessors := make(map[string]map[string]struct{})
	for k, vs := range r.controlPredecessors {
		controlPredecessors[k] = make(map[string]struct{})
		for _, v := range vs {
			controlPredecessors[k][v] = struct{}{}
		}
	}

	return &channelManager{
		channels:            chs,
		successors:          r.successors,
		dataPredecessors:    dataPredecessors,
		controlPredecessors: controlPredecessors,
		edgeHandlerManager:    r.edgeHandlerManager,
		preNodeHandlerManager: r.preNodeHandlerManager,
	}
}

func (r *runner) initTemporalTaskManager() *TaskManager {
	return &TaskManager{
		pendingTasks: make(map[string]*Task),
		futures:      make(map[string]workflow.Future),
		subgraphChans: make(map[string]workflow.Channel),
	}
}

// calculateBranch determines the next nodes based on branch conditions (following eino's logic)
func (r *runner) calculateBranch(ctx workflow.Context, curNodeKey string, startChan *chanCall, input []any, cm *channelManager) ([]string, error) {
	if len(input) < len(startChan.writeToBranches) {
		return nil, fmt.Errorf("calculate next input length is shorter than branches")
	}

	ret := make([]string, 0, len(startChan.writeToBranches))
	skippedNodes := make(map[string]struct{})

	for i, branch := range startChan.writeToBranches {
		// Handle pre-branch processing (following eino's pattern)
		processedInput := input[i]
		if r.preBranchHandlerManager != nil {
			var err error
			processedInput, err = r.preBranchHandlerManager.handle(curNodeKey, i, input[i])
			if err != nil {
				return nil, fmt.Errorf("branch[%s]-[%d] pre handler fail: %w", curNodeKey, branch.idx, err)
			}
		}

		// Execute branch condition to get next nodes
		nextNode, err := branch.condition(ctx, processedInput)
		if err != nil {
			return nil, fmt.Errorf("branch condition execution error: %w", err)
		}

		// Validate that the returned node is in the expected end nodes
		if !branch.endNodes[nextNode] {
			return nil, fmt.Errorf("branch returned unexpected end node: %s", nextNode)
		}

		ret = append(ret, nextNode)

		// Mark nodes not selected by this branch as skipped
		for node := range branch.endNodes {
			if node != nextNode {
				skippedNodes[node] = struct{}{}
			}
		}
	}

	// Remove nodes from skipped list if they were selected by any branch
	var skippedNodeList []string
	for skipped := range skippedNodes {
		if !slices.Contains(ret, skipped) {
			skippedNodeList = append(skippedNodeList, skipped)
		}
	}

	// Report branch decision to channel manager
	if cm != nil {
		err := cm.reportBranch(curNodeKey, skippedNodeList)
		if err != nil {
			return nil, err
		}
	}

	return ret, nil
}

// copyItem creates multiple copies of an item for distribution (following eino's logic)
func (r *runner) copyItem(item any, n int) []any {
	if n < 2 {
		return []any{item}
	}

	ret := make([]any, n)
	// For temporal workflows, we simply copy the reference
	// In the future, if streaming is needed, additional logic can be added here
	for i := range ret {
		ret[i] = item
	}

	return ret
}
