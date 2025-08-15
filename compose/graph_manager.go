package compose

import (
	"fmt"
	"maps"
	"reflect"
	"github.com/Nickqiaoo/temporalgraph/internal"

	"go.temporal.io/sdk/workflow"
)

type channel interface {
	reportValues(map[string]any) error
	reportDependencies([]string)
	reportSkip([]string) bool
	get() (any, bool, error)
	convertValues(fn func(map[string]any) error) error
	load(channel) error
}

type temporalChannel struct {
	zeroValue func() any

	controlPredecessors map[string]dependencyState
	values              map[string]any
	dataPredecessors    map[string]bool
	skipped             bool
}

type edgeHandlerManager struct {
	h map[string]map[string][]handlerPair
}

func (e *edgeHandlerManager) handle(from, to string, value any) (any, error) {
	if _, ok := e.h[from]; !ok {
		return value, nil
	}
	if _, ok := e.h[from][to]; !ok {
		return value, nil
	}
	for _, v := range e.h[from][to] {
		var err error
		value, err = v.invoke(value)
		if err != nil {
			return nil, err
		}
	}
	return value, nil
}

type preNodeHandlerManager struct {
	h map[string][]handlerPair
}

func (p *preNodeHandlerManager) handle(nodeKey string, value any) (any, error) {
	if _, ok := p.h[nodeKey]; !ok {
		return value, nil
	}
	for _, v := range p.h[nodeKey] {
		var err error
		value, err = v.invoke(value)
		if err != nil {
			return nil, err
		}
	}
	return value, nil
}

type preBranchHandlerManager struct {
	h map[string][][]handlerPair
}

func (p *preBranchHandlerManager) handle(nodeKey string, idx int, value any) (any, error) {
	if _, ok := p.h[nodeKey]; !ok {
		return value, nil
	}

	for _, v := range p.h[nodeKey][idx] {
		var err error
		value, err = v.invoke(value)
		if err != nil {
			return nil, err
		}
	}
	return value, nil
}

type channelManager struct {
	channels map[string]channel

	successors          map[string][]string
	dataPredecessors    map[string]map[string]struct{}
	controlPredecessors map[string]map[string]struct{}

	edgeHandlerManager    *edgeHandlerManager
	preNodeHandlerManager *preNodeHandlerManager
}

func newTemporalChannel(controlDeps []string, dataDeps []string, zeroValue func() any) *temporalChannel {
	deps := make(map[string]dependencyState, len(controlDeps))
	for _, dep := range controlDeps {
		deps[dep] = dependencyStateWaiting
	}

	indirect := make(map[string]bool, len(dataDeps))
	for _, dep := range dataDeps {
		indirect[dep] = false
	}

	return &temporalChannel{
		values:              make(map[string]any),
		controlPredecessors: deps,
		dataPredecessors:    indirect,
		zeroValue:           zeroValue,
	}
}

func (ch *temporalChannel) reportValues(values map[string]any) error {
	if ch.skipped {
		return nil
	}

	for k, v := range values {
		if _, ok := ch.dataPredecessors[k]; !ok {
			continue
		}
		ch.dataPredecessors[k] = true
		ch.values[k] = v
	}
	return nil
}

func (ch *temporalChannel) reportDependencies(dependencies []string) {
	if ch.skipped {
		return
	}

	for _, dep := range dependencies {
		if _, ok := ch.controlPredecessors[dep]; ok {
			ch.controlPredecessors[dep] = dependencyStateReady
		}
	}
}

func (ch *temporalChannel) reportSkip(keys []string) bool {
	for _, k := range keys {
		if _, ok := ch.controlPredecessors[k]; ok {
			ch.controlPredecessors[k] = dependencyStateSkipped
		}
		if _, ok := ch.dataPredecessors[k]; ok {
			ch.dataPredecessors[k] = true
		}
	}

	allSkipped := true
	for _, state := range ch.controlPredecessors {
		if state != dependencyStateSkipped {
			allSkipped = false
			break
		}
	}
	ch.skipped = allSkipped
	return allSkipped
}

func (ch *temporalChannel) get() (any, bool, error) {
	if ch.skipped {
		return nil, false, nil
	}

	if len(ch.controlPredecessors)+len(ch.dataPredecessors) == 0 {
		return nil, false, nil
	}

	for _, state := range ch.controlPredecessors {
		if state == dependencyStateWaiting {
			return nil, false, nil
		}
	}
	for _, ready := range ch.dataPredecessors {
		if !ready {
			return nil, false, nil
		}
	}

	defer func() {
		ch.values = make(map[string]any)
		for k := range ch.controlPredecessors {
			ch.controlPredecessors[k] = dependencyStateWaiting
		}
		for k := range ch.dataPredecessors {
			ch.dataPredecessors[k] = false
		}
	}()

	valueList := make([]any, len(ch.values))
	names := make([]string, len(ch.values))
	i := 0
	for k, value := range ch.values {
		valueList[i] = value
		names[i] = k
		i++
	}

	if len(valueList) == 0 {
		return ch.zeroValue(), true, nil
	}
	if len(valueList) == 1 {
		return valueList[0], true, nil
	}

	v, err := mergeValues(valueList, names)
	if err != nil {
		return nil, false, err
	}
	return v, true, nil
}

func mergeValues(vs []any, names []string) (any, error) {
	v0 := reflect.ValueOf(vs[0])
	t0 := v0.Type()

	if fn := internal.GetMergeFunc(t0); fn != nil {
		return fn(vs)
	}

	return nil, fmt.Errorf("(mergeValues) unsupported type: %v", t0)
}

func (ch *temporalChannel) convertValues(fn func(map[string]any) error) error {
	return fn(ch.values)
}

func (ch *temporalChannel) load(other channel) error {
	if otherTemporal, ok := other.(*temporalChannel); ok {
		ch.values = make(map[string]any)
		maps.Copy(ch.values, otherTemporal.values)
		ch.controlPredecessors = make(map[string]dependencyState)
		maps.Copy(ch.controlPredecessors, otherTemporal.controlPredecessors)
		ch.dataPredecessors = make(map[string]bool)
		maps.Copy(ch.dataPredecessors, otherTemporal.dataPredecessors)
		ch.skipped = otherTemporal.skipped
	}
	return nil
}

func (c *channelManager) loadChannels(channels map[string]channel) error {
	for key, ch := range c.channels {
		if nCh, ok := channels[key]; ok {
			if err := ch.load(nCh); err != nil {
				return fmt.Errorf("load channel[%s] fail: %w", key, err)
			}
		}
	}
	return nil
}

func (c *channelManager) updateValues(_ workflow.Context, values map[string]map[string]any) error {
	for target, fromMap := range values {
		toChannel, ok := c.channels[target]
		if !ok {
			return fmt.Errorf("target channel doesn't existed: %s", target)
		}
		dps, ok := c.dataPredecessors[target]
		if !ok {
			dps = map[string]struct{}{}
		}
		nFromMap := make(map[string]any, len(fromMap))
		for from, value := range fromMap {
			var err error

			if _, ok = dps[from]; ok {
				nFromMap[from], err = c.edgeHandlerManager.handle(from, target, value)
				if err != nil {
					return fmt.Errorf("edge handler fail: %w", err)
				}
			}
		}

		err := toChannel.reportValues(nFromMap)
		if err != nil {
			return fmt.Errorf("update target channel[%s] fail: %w", target, err)
		}
	}
	return nil
}

func (c *channelManager) updateDependencies(_ workflow.Context, dependenciesMap map[string][]string) error {
	for target, dependencies := range dependenciesMap {
		toChannel, ok := c.channels[target]
		if !ok {
			return fmt.Errorf("target channel doesn't existed: %s", target)
		}
		cps, ok := c.controlPredecessors[target]
		if !ok {
			cps = map[string]struct{}{}
		}
		var deps []string
		for _, from := range dependencies {
			if _, ok = cps[from]; ok {
				deps = append(deps, from)
			}
		}

		toChannel.reportDependencies(deps)
	}
	return nil
}

func (c *channelManager) getFromReadyChannels(_ workflow.Context) (map[string]any, error) {
	result := make(map[string]any)
	for target, ch := range c.channels {
		v, ready, err := ch.get()
		if err != nil {
			return nil, fmt.Errorf("get value from ready channel[%s] fail: %w", target, err)
		}
		if ready {
			v, err = c.preNodeHandlerManager.handle(target, v)
			if err != nil {
				return nil, err
			}
			result[target] = v
		}
	}
	return result, nil
}

func (c *channelManager) updateAndGet(ctx workflow.Context, values map[string]map[string]any, dependencies map[string][]string) (map[string]any, error) {
	err := c.updateValues(ctx, values)
	if err != nil {
		return nil, fmt.Errorf("update channel fail: %w", err)
	}
	err = c.updateDependencies(ctx, dependencies)
	if err != nil {
		return nil, fmt.Errorf("update channel fail: %w", err)
	}
	return c.getFromReadyChannels(ctx)
}

func (c *channelManager) reportBranch(from string, skippedNodes []string) error {
    var nKeys []string
    for _, node := range skippedNodes {
        skipped := c.channels[node].reportSkip([]string{from})
        if skipped {
            nKeys = append(nKeys, node)
        }
    }

    for i := 0; i < len(nKeys); i++ {
        key := nKeys[i]
        if _, ok := c.successors[key]; !ok {
            return fmt.Errorf("unknown node: %s", key)
        }
        for _, successor := range c.successors[key] {
            skipped := c.channels[successor].reportSkip([]string{key})
            if skipped {
                nKeys = append(nKeys, successor)
            }
        }
    }
    return nil
}

// Task represents a temporal activity task (similar to eino's task)
type Task struct {
    nodeKey string
    call    *chanCall
    input   any
    output  any
    err     error
}

// TaskManager manages temporal activity execution (similar to eino's taskManager)
type TaskManager struct {
    pendingTasks map[string]*Task
    futures      map[string]workflow.Future
    subgraphChans  map[string]workflow.Channel
}

// submitTemporalTasks executes activities/subgraphs in parallel using temporal workflow
func (tm *TaskManager) submitTemporalTasks(ctx workflow.Context, tasks []*Task) error {
    for _, task := range tasks {
        if task.call.action != nil {
            // Check if this is a subgraph by examining the action's metadata
            if task.call.action.meta != nil && task.call.action.meta.component == ComponentOfSubGraph {
				t := task
				tm.pendingTasks[task.nodeKey] = task

				ch := workflow.NewChannel(ctx)            
				tm.subgraphChans[task.nodeKey] = ch
				workflow.Go(ctx, func(gCtx workflow.Context) {
					res, err := t.call.action.i(gCtx, t.input)
					if err != nil {
						t.err = err
					}
					t.output = res
					ch.Send(gCtx, struct{}{})
					ch.Close()
				})
            } else if task.call.action.activity != nil {
                // Handle inputKey: if set, extract the keyed value from input map for the activity
                inVal := task.input
                if task.call.action.nodeInfo != nil && task.call.action.nodeInfo.inputKey != "" {
                    mp, ok := inVal.(map[string]any)
                    if !ok {
                        return fmt.Errorf("node[%s] expects map input for key '%s'", task.nodeKey, task.call.action.nodeInfo.inputKey)
                    }
                    v, ok := mp[task.call.action.nodeInfo.inputKey]
                    if !ok {
                        return fmt.Errorf("cannot find input key: %s", task.call.action.nodeInfo.inputKey)
                    }
                    inVal = v
                }

                activityCtx := workflow.WithActivityOptions(ctx, task.call.action.opt)
                future := workflow.ExecuteActivity(activityCtx, task.call.action.activity, inVal)

                tm.futures[task.nodeKey] = future
                tm.pendingTasks[task.nodeKey] = task
            }
        }
    }
    return nil
}

// waitForCompletion waits for temporal activities to complete using workflow.Select
func (tm *TaskManager) waitForCompletion(ctx workflow.Context) []*Task {
    if len(tm.futures) == 0 && len(tm.subgraphChans) == 0 {
        return nil
    }

    selector := workflow.NewSelector(ctx)
    completedTasks := make([]*Task, 0, len(tm.futures)+len(tm.subgraphChans))

    // Add all futures to selector
    for nodeKey, future := range tm.futures {
        // capture loop variable
        nk := nodeKey
        task := tm.pendingTasks[nk]

        selector.AddFuture(future, func(f workflow.Future) {
            // Get result from completed activity
            var result any
            task.err = f.Get(ctx, &result)
            // Handle outputKey: if set, wrap the result into a map under the key
            if task.err == nil && task.call.action != nil && task.call.action.nodeInfo != nil && task.call.action.nodeInfo.outputKey != "" {
                result = map[string]any{task.call.action.nodeInfo.outputKey: result}
            }
            task.output = result

            completedTasks = append(completedTasks, task)

            // Remove from pending
            delete(tm.futures, nk)
            delete(tm.pendingTasks, nk)
        })
    }
	for nodeKey, ch := range tm.subgraphChans {
		nk := nodeKey
		task := tm.pendingTasks[nk]
	
		selector.AddReceive(ch, func(c workflow.ReceiveChannel, more bool) {
			completedTasks = append(completedTasks, task)
	
			delete(tm.subgraphChans, nk)
			delete(tm.pendingTasks, nk)
		})
	}
    // Wait until all activities complete
    for len(tm.futures) > 0 || len(tm.subgraphChans) > 0 {
        selector.Select(ctx)
    }

    return completedTasks
}
