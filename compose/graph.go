package compose

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"go.temporal.io/sdk/workflow"
)

// Graph constants
const (
	START = "start"
	END   = "end"
)

type chanCall struct {
	action          *composableRunnable
	writeTo         []string
	controls        []string
	writeToBranches []*GraphBranch
}

// graph is the internal non-generic graph structure following eino's pattern
type graph struct {
	nodes        map[string]*graphNode
	controlEdges map[string][]string
	dataEdges    map[string][]string
	branches     map[string][]*GraphBranch

	startNodes []string
	endNodes   []string

	toValidateMap map[string][]struct {
		endNode  string
		mappings []*FieldMapping
	}

	expectedInputType, expectedOutputType reflect.Type

	*genericHelper

	fieldMappingRecords map[string][]*FieldMapping

	buildError error
	compiled   bool

	cmp component

	handlerOnEdges   map[string]map[string][]handlerPair
	handlerPreNode   map[string][]handlerPair
	handlerPreBranch map[string][][]handlerPair
}

// Graph is the generic wrapper for the graph, following eino's pattern
type Graph[I, O any] struct {
	*graph
}

// newGraphConfig contains configuration for creating a new graph
type newGraphConfig struct {
	inputType, outputType reflect.Type
	gh                    *genericHelper
	cmp                   component
}

// newGraphFromGeneric creates a new graph using generic types, following eino's pattern
func newGraphFromGeneric[I, O any](
	cmp component,
) *graph {
	return newGraph(&newGraphConfig{
		inputType:  reflect.TypeOf((*I)(nil)).Elem(),
		outputType: reflect.TypeOf((*O)(nil)).Elem(),
		gh:         newGenericHelper[I, O](),
		cmp:        cmp,
	})
}

// newGraph creates a new graph from configuration
func newGraph(cfg *newGraphConfig) *graph {
	return &graph{
		nodes:        make(map[string]*graphNode),
		controlEdges: make(map[string][]string),
		dataEdges:    make(map[string][]string),
		branches:     make(map[string][]*GraphBranch),
		toValidateMap: make(map[string][]struct {
			endNode  string
			mappings []*FieldMapping
		}),
		expectedInputType:   cfg.inputType,
		expectedOutputType:  cfg.outputType,
		genericHelper:       cfg.gh,
		fieldMappingRecords: make(map[string][]*FieldMapping),
		cmp:                 cfg.cmp,
		handlerOnEdges:      make(map[string]map[string][]handlerPair),
		handlerPreNode:      make(map[string][]handlerPair),
		handlerPreBranch:    make(map[string][][]handlerPair),
	}
}

// NewGraph creates a new temporal-based graph following eino's pattern
func NewGraph[I, O any]() *Graph[I, O] {
	return &Graph[I, O]{
		newGraphFromGeneric[I, O](
			ComponentOfGraph,
		),
	}
}

// AddGraphNode adds a sub-graph as a node in the current graph
func (g *graph) AddGraphNode(key string, subGraph AnyGraph, opts ...GraphAddNodeOpt) (err error) {
	if g.buildError != nil {
		return g.buildError
	}

	if g.compiled {
		return ErrGraphCompiled
	}

	defer func() {
		if err != nil {
			g.buildError = err
		}
	}()

	if key == END || key == START {
		return fmt.Errorf("node '%s' is reserved, cannot add manually", key)
	}

	if _, ok := g.nodes[key]; ok {
		return fmt.Errorf("node '%s' already present", key)
	}

	// Get node info and options
	nodeInfo, _ := getNodeInfo(opts...)

	// Create subgraph node - will be compiled later
	node := &graphNode{
		g: subGraph, // Store the subgraph instead of activity
		executorMeta: &executorMeta{
			component: ComponentOfSubGraph,
		},
		nodeInfo: nodeInfo,
		opts:     opts,
	}

	g.nodes[key] = node
	return nil
}

// AddBranch adds a branch to the graph, following eino's pattern
// e.g.
//
//	condition := func(ctx workflow.Context, in string) (string, error) {
//		return "next_node_key", nil
//	}
//	endNodes := map[string]bool{"path01": true, "path02": true}
//	branch := NewGraphBranch(condition, endNodes)
//
//	graph.AddBranch("start_node_key", branch)
func (g *graph) AddBranch(startNode string, branch *GraphBranch) error {
	return g.addBranch(startNode, branch, false)
}

// addBranch is the internal implementation for adding branches, following eino's pattern
func (g *graph) addBranch(startNode string, branch *GraphBranch, skipData bool) error {
	if g.buildError != nil {
		return g.buildError
	}

	if g.compiled {
		return ErrGraphCompiled
	}

	var err error
	defer func() {
		if err != nil {
			g.buildError = err
		}
	}()

	if startNode == END {
		return fmt.Errorf("END cannot be a start node")
	}

	if _, ok := g.nodes[startNode]; !ok && startNode != START {
		return fmt.Errorf("branch start node '%s' needs to be added to graph first", startNode)
	}

	// Initialize branch handlers if not exists
	if _, ok := g.handlerPreBranch[startNode]; !ok {
		g.handlerPreBranch[startNode] = [][]handlerPair{}
	}
	branch.idx = len(g.handlerPreBranch[startNode])

	// Type checking for branch condition input
	startNodeOutputType := g.getNodeOutputType(startNode)
	if startNodeOutputType != nil && branch.inputType != nil {
		result := checkAssignable(startNodeOutputType, branch.inputType)
		switch result {
		case assignableTypeMustNot:
			return fmt.Errorf("condition's input type[%s] and start node[%s]'s output type[%s] are mismatched",
				branch.inputType.String(), startNode, startNodeOutputType.String())
		case assignableTypeMay:
			// Add runtime type converter if needed
			g.handlerPreBranch[startNode] = append(g.handlerPreBranch[startNode], []handlerPair{g.getNodeGenericHelper(startNode).inputConverter})
		default:
			g.handlerPreBranch[startNode] = append(g.handlerPreBranch[startNode], []handlerPair{})
		}
	} else {
		// No type checking possible, add empty handler
		g.handlerPreBranch[startNode] = append(g.handlerPreBranch[startNode], []handlerPair{})
	}

	if !skipData {
		for endNode := range branch.endNodes {
			if _, ok := g.nodes[endNode]; !ok {
				if endNode != END {
					return fmt.Errorf("branch end node '%s' needs to be added to graph first", endNode)
				}
			}

			g.addToValidateMap(startNode, endNode, nil)
			err = g.updateToValidateMap()
			if err != nil {
				return err
			}

			if startNode == START {
				g.startNodes = append(g.startNodes, endNode)
			}
			if endNode == END {
				g.endNodes = append(g.endNodes, startNode)
			}
		}
	} else {
		for endNode := range branch.endNodes {
			if startNode == START {
				g.startNodes = append(g.startNodes, endNode)
			}
			if endNode == END {
				g.endNodes = append(g.endNodes, startNode)
			}
		}
		branch.noDataFlow = true
	}

	g.branches[startNode] = append(g.branches[startNode], branch)

	return nil
}

// extractActivityTypes extracts input and output types from activity function signature
func extractActivityTypes(activity any) (inputType, outputType reflect.Type, err error) {
	activityType := reflect.TypeOf(activity)
	if activityType.Kind() != reflect.Func {
		return nil, nil, fmt.Errorf("activity must be a function, got %s", activityType.Kind())
	}

	// Validate function signature: func(ctx workflow.Context, input I) (output O, err error)
	if activityType.NumIn() < 2 {
		return nil, nil, fmt.Errorf("activity function must have at least 2 parameters (workflow.Context, input)")
	}

	// Check first parameter is workflow.Context
	expectedCtxType := reflect.TypeOf((*context.Context)(nil)).Elem()
	if !activityType.In(0).Implements(expectedCtxType) {
		return nil, nil, fmt.Errorf("first parameter must be context.Context")
	}

	// Extract input type (second parameter)
	inputType = activityType.In(1)

	// Extract output type (first return value, should be before error)
	if activityType.NumOut() >= 2 {
		// Check if last return value is error
		errorType := reflect.TypeOf((*error)(nil)).Elem()
		if activityType.Out(activityType.NumOut()-1).Implements(errorType) {
			outputType = activityType.Out(0) // First return value before error
		} else {
			return nil, nil, fmt.Errorf("activity function must return (output, error)")
		}
	} else {
		return nil, nil, fmt.Errorf("activity function must return (output, error)")
	}

	return inputType, outputType, nil
}

// AddNode adds an activity node to the graph, similar to eino's addNode
func (g *graph) AddNode(key string, activity any, input any, acopt workflow.ActivityOptions, opts ...GraphAddNodeOpt) (err error) {
	if g.buildError != nil {
		return g.buildError
	}

	if g.compiled {
		return ErrGraphCompiled
	}

	defer func() {
		if err != nil {
			g.buildError = err
		}
	}()

	if key == END || key == START {
		return fmt.Errorf("node '%s' is reserved, cannot add manually", key)
	}

	if _, ok := g.nodes[key]; ok {
		return fmt.Errorf("node '%s' already present", key)
	}

	// Get node info and options
	nodeInfo, _ := getNodeInfo(opts...)

	// Extract input and output types from activity function signature
	inputType, outputType, err := extractActivityTypes(activity)
	if err != nil {
		return fmt.Errorf("failed to extract activity types: %w", err)
	}

	// Create activity node with extracted types
	node := &graphNode{
		cr: &composableRunnable{
			activity:      activity,
			inputType:     inputType,
			outputType:    outputType,
			genericHelper: newGenericHelper[any, any](),
			// Store activity options for temporal execution
			opt: acopt,
		},
		executorMeta: &executorMeta{
			component: ComponentOfActivity,
		},
		nodeInfo: nodeInfo,
		opts:     opts,
	}

	g.nodes[key] = node
	return nil
}

// AddEdge adds an edge to the temporal graph, following eino's addEdgeWithMappings logic
func (g *graph) AddEdge(startNode, endNode string) error {
	return g.addEdgeWithMappings(startNode, endNode, false, false)
}

func (g *graph) addEdgeWithMappings(startNode, endNode string, noControl bool, noData bool, mappings ...*FieldMapping) error {
	if g.buildError != nil {
		return g.buildError
	}
	if g.compiled {
		return ErrGraphCompiled
	}

	if noControl && noData {
		return fmt.Errorf("edge[%s]-[%s] cannot be both noDirectDependency and noDataFlow", startNode, endNode)
	}

	var err error
	defer func() {
		if err != nil {
			g.buildError = err
		}
	}()

	if startNode == END {
		return fmt.Errorf("END cannot be a start node")
	}
	if endNode == START {
		return fmt.Errorf("START cannot be an end node")
	}

	if _, ok := g.nodes[startNode]; !ok && startNode != START {
		return fmt.Errorf("edge start node '%s' needs to be added to graph first", startNode)
	}
	if _, ok := g.nodes[endNode]; !ok && endNode != END {
		return fmt.Errorf("edge end node '%s' needs to be added to graph first", endNode)
	}

	if !noControl {
		// Check for duplicate control edges
		if slices.Contains(g.controlEdges[startNode], endNode) {
			return fmt.Errorf("control edge[%s]-[%s] have been added yet", startNode, endNode)
		}

		g.controlEdges[startNode] = append(g.controlEdges[startNode], endNode)
		if startNode == START {
			g.startNodes = append(g.startNodes, endNode)
		}
		if endNode == END {
			g.endNodes = append(g.endNodes, startNode)
		}
	}

	if !noData {
		// Check for duplicate data edges
		if slices.Contains(g.dataEdges[startNode], endNode) {
			return fmt.Errorf("data edge[%s]-[%s] have been added yet", startNode, endNode)
		}

		g.addToValidateMap(startNode, endNode, mappings)
		err = g.updateToValidateMap()
		if err != nil {
			return err
		}
		g.dataEdges[startNode] = append(g.dataEdges[startNode], endNode)
	}

	return nil
}

// addToValidateMap mimics eino's validation mapping system
func (g *graph) addToValidateMap(startNode, endNode string, mapping []*FieldMapping) {
	g.toValidateMap[startNode] = append(g.toValidateMap[startNode], struct {
		endNode  string
		mappings []*FieldMapping
	}{endNode: endNode, mappings: mapping})
}

// updateToValidateMap follows eino's type validation logic for temporal activities
func (g *graph) updateToValidateMap() error {
	var startNodeOutputType, endNodeInputType reflect.Type
	for {
		hasChanged := false
		for startNode := range g.toValidateMap {
			startNodeOutputType = g.getNodeOutputType(startNode)

			for i := 0; i < len(g.toValidateMap[startNode]); i++ {
				endNode := g.toValidateMap[startNode][i]

				endNodeInputType = g.getNodeInputType(endNode.endNode)
				if startNodeOutputType == nil && endNodeInputType == nil {
					continue
				}

				// update toValidateMap
				g.toValidateMap[startNode] = append(g.toValidateMap[startNode][:i], g.toValidateMap[startNode][i+1:]...)
				i--

				hasChanged = true
				// assume that START and END type isn't empty
				if startNodeOutputType != nil && endNodeInputType == nil {
					if g.nodes[endNode.endNode] != nil && g.nodes[endNode.endNode].cr != nil {
						g.nodes[endNode.endNode].cr.inputType = startNodeOutputType
						g.nodes[endNode.endNode].cr.outputType = g.nodes[endNode.endNode].cr.inputType
						g.nodes[endNode.endNode].cr.genericHelper = g.getNodeGenericHelper(startNode).forSuccessorPassthrough()
					}
				} else if startNodeOutputType == nil /* redundant condition && endNodeInputType != nil */ {
					if g.nodes[startNode] != nil && g.nodes[startNode].cr != nil {
						g.nodes[startNode].cr.inputType = endNodeInputType
						g.nodes[startNode].cr.outputType = g.nodes[startNode].cr.inputType
						g.nodes[startNode].cr.genericHelper = g.getNodeGenericHelper(endNode.endNode).forPredecessorPassthrough()
					}
				} else if len(endNode.mappings) == 0 {
					// common node check
					result := checkAssignable(startNodeOutputType, endNodeInputType)
					switch result {
					case assignableTypeMustNot:
						return fmt.Errorf("graph edge[%s]-[%s]: start node's output type[%s] and end node's input type[%s] mismatch",
							startNode, endNode.endNode, startNodeOutputType.String(), endNodeInputType.String())
					case assignableTypeMay:
						// add runtime check edges
						if _, ok := g.handlerOnEdges[startNode]; !ok {
							g.handlerOnEdges[startNode] = make(map[string][]handlerPair)
						}
						g.handlerOnEdges[startNode][endNode.endNode] = append(g.handlerOnEdges[startNode][endNode.endNode], g.getNodeGenericHelper(endNode.endNode).inputConverter)
					}
					continue
				}

				if len(endNode.mappings) > 0 {
					if _, ok := g.handlerOnEdges[startNode]; !ok {
						g.handlerOnEdges[startNode] = make(map[string][]handlerPair)
					}
					g.fieldMappingRecords[endNode.endNode] = append(g.fieldMappingRecords[endNode.endNode], endNode.mappings...)

					// field mapping check
					checker, uncheckedSourcePaths, err := validateFieldMapping(g.getNodeOutputType(startNode), g.getNodeInputType(endNode.endNode), endNode.mappings)
					if err != nil {
						return err
					}

					g.handlerOnEdges[startNode][endNode.endNode] = append(g.handlerOnEdges[startNode][endNode.endNode], handlerPair{
						invoke: func(value any) (any, error) {
							return fieldMap(endNode.mappings, false, uncheckedSourcePaths)(value)
						},
					})

					if checker != nil {
						g.handlerOnEdges[startNode][endNode.endNode] = append(g.handlerOnEdges[startNode][endNode.endNode], *checker)
					}
				}
			}
		}
		if !hasChanged {
			break
		}
	}

	return nil
}

type AnyGraph interface {
	getGenericHelper() *genericHelper
	compile(ctx workflow.Context, options *graphCompileOptions) (*composableRunnable, error)
	inputType() reflect.Type
	outputType() reflect.Type
	component() component
}

// Compile compiles the temporal graph into a runnable executor, following eino's compile logic
func (g *Graph[I, O]) Compile(ctx workflow.Context, opts ...GraphCompileOption) (Runnable[I, O], error) {
	return compileAnyGraph[I, O](ctx, g, opts...)
}

// AddGraphNode adds a sub-graph to the typed graph
func (g *Graph[I, O]) AddGraphNode(key string, subGraph AnyGraph, opts ...GraphAddNodeOpt) error {
	return g.graph.AddGraphNode(key, subGraph, opts...)
}

// AddBranch adds a branch to the typed graph
func (g *Graph[I, O]) AddBranch(startNode string, branch *GraphBranch) error {
	return g.graph.AddBranch(startNode, branch)
}

func compileAnyGraph[I, O any](ctx workflow.Context, g AnyGraph, opts ...GraphCompileOption) (Runnable[I, O], error) {
	option := newGraphCompileOptions(opts...)

	cr, err := g.compile(ctx, option)
	if err != nil {
		return nil, err
	}

	cr.meta = &executorMeta{
		component: g.component(),
	}

	cr.nodeInfo = &nodeInfo{
		name: option.graphName,
	}

	rp, err := toGenericRunnable[I, O](cr)
	if err != nil {
		return nil, err
	}

	return rp, nil
}

func (g *graph) compile(ctx workflow.Context, opt *graphCompileOptions) (*composableRunnable, error) {
	if g.buildError != nil {
		return nil, g.buildError
	}

	if len(g.startNodes) == 0 {
		return nil, errors.New("start node not set")
	}
	if len(g.endNodes) == 0 {
		return nil, errors.New("end node not set")
	}

	// toValidateMap isn't empty means there are nodes that cannot infer type
	for _, v := range g.toValidateMap {
		if len(v) > 0 {
			return nil, fmt.Errorf("some node's input or output types cannot be inferred: %v", g.toValidateMap)
		}
	}

	for key := range g.fieldMappingRecords {
		// not allowed to map multiple fields to the same field
		toMap := make(map[string]bool)
		for _, mapping := range g.fieldMappingRecords[key] {
			if _, ok := toMap[mapping.to]; ok {
				return nil, fmt.Errorf("duplicate mapping target field: %s of node[%s]", mapping.to, key)
			}
			toMap[mapping.to] = true
		}

		// add map to input converter
		g.handlerPreNode[key] = append(g.handlerPreNode[key], g.getNodeGenericHelper(key).inputFieldMappingConverter)
	}

	chanSubscribeTo := make(map[string]*chanCall)
	for name, node := range g.nodes {

		r, err := node.compileIfNeeded(ctx)
		if err != nil {
			return nil, err
		}

		chCall := &chanCall{
			action:   r,
			writeTo:  g.dataEdges[name],
			controls: g.controlEdges[name],
		}

		branches := g.branches[name]
		if len(branches) > 0 {
			branchRuns := make([]*GraphBranch, 0, len(branches))
			branchRuns = append(branchRuns, branches...)

			chCall.writeToBranches = branchRuns
		}

		chanSubscribeTo[name] = chCall
	}

	dataPredecessors := make(map[string][]string)
	controlPredecessors := make(map[string][]string)
	for start, ends := range g.controlEdges {
		for _, end := range ends {
			if _, ok := controlPredecessors[end]; !ok {
				controlPredecessors[end] = []string{start}
			} else {
				controlPredecessors[end] = append(controlPredecessors[end], start)
			}
		}
	}
	for start, ends := range g.dataEdges {
		for _, end := range ends {
			if _, ok := dataPredecessors[end]; !ok {
				dataPredecessors[end] = []string{start}
			} else {
				dataPredecessors[end] = append(dataPredecessors[end], start)
			}
		}
	}
	for start, branches := range g.branches {
		for _, branch := range branches {
			for end := range branch.endNodes {
				if _, ok := controlPredecessors[end]; !ok {
					controlPredecessors[end] = []string{start}
				} else {
					controlPredecessors[end] = append(controlPredecessors[end], start)
				}

				if !branch.noDataFlow {
					if _, ok := dataPredecessors[end]; !ok {
						dataPredecessors[end] = []string{start}
					} else {
						dataPredecessors[end] = append(dataPredecessors[end], start)
					}
				}
			}
		}
	}

	inputChannels := &chanCall{
		writeTo:         g.dataEdges[START],
		controls:        g.controlEdges[START],
		writeToBranches: make([]*GraphBranch, len(g.branches[START])),
	}
	copy(inputChannels.writeToBranches, g.branches[START])

	r := &runner{
		chanSubscribeTo:     chanSubscribeTo,
		controlPredecessors: controlPredecessors,
		dataPredecessors:    dataPredecessors,

		inputChannels: inputChannels,

		inputType:     g.inputType(),
		outputType:    g.outputType(),
		genericHelper: g.genericHelper,

		preBranchHandlerManager: &preBranchHandlerManager{h: g.handlerPreBranch},
		preNodeHandlerManager:   &preNodeHandlerManager{h: g.handlerPreNode},
		edgeHandlerManager:      &edgeHandlerManager{h: g.handlerOnEdges},
	}

	successors := make(map[string][]string)
	for ch := range r.chanSubscribeTo {
		successors[ch] = getSuccessors(r.chanSubscribeTo[ch])
	}
	r.successors = successors

	err := validateDAG(r.chanSubscribeTo, controlPredecessors)
	if err != nil {
		return nil, err
	}

	if opt != nil {
		r.interruptBeforeNodes = opt.interruptBeforeNodes
		r.interruptAfterNodes = opt.interruptAfterNodes
		r.options = *opt
	}

	g.compiled = true

	return r.toComposableRunnable(), nil
}

func getSuccessors(c *chanCall) []string {
	ret := make([]string, len(c.writeTo))
	copy(ret, c.writeTo)
	ret = append(ret, c.controls...)
	for _, branch := range c.writeToBranches {
		for node := range branch.endNodes {
			ret = append(ret, node)
		}
	}
	return ret
}

func (g *graph) getNodeGenericHelper(name string) *genericHelper {
	switch name {
	case START:
		return g.genericHelper.forPredecessorPassthrough()
	case END:
		return g.genericHelper.forSuccessorPassthrough()
	}
	return g.nodes[name].getGenericHelper()
}

func (g *graph) getNodeInputType(name string) reflect.Type {
	switch name {
	case START:
		return g.inputType()
	case END:
		return g.outputType()
	}
	return g.nodes[name].inputType()
}

func (g *graph) getNodeOutputType(name string) reflect.Type {
	switch name {
	case START:
		return g.inputType()
	case END:
		return g.outputType()
	}
	return g.nodes[name].outputType()
}
func (g *graph) getGenericHelper() *genericHelper {
	return g.genericHelper
}

func (g *graph) inputType() reflect.Type {
	return g.expectedInputType
}

func (g *graph) outputType() reflect.Type {
	return g.expectedOutputType
}
func (g *graph) component() component {
	return g.cmp
}

func validateDAG(chanSubscribeTo map[string]*chanCall, controlPredecessors map[string][]string) error {
	m := map[string]int{}
	for node := range chanSubscribeTo {
		if edges, ok := controlPredecessors[node]; ok {
			m[node] = len(edges)
			for _, pre := range edges {
				if pre == START {
					m[node] -= 1
				}
			}
		} else {
			m[node] = 0
		}
	}
	hasChanged := true
	for hasChanged {
		hasChanged = false
		for node := range m {
			if m[node] == 0 {
				hasChanged = true
				for _, subNode := range chanSubscribeTo[node].controls {
					if subNode == END {
						continue
					}
					m[subNode]--
				}
				for _, subBranch := range chanSubscribeTo[node].writeToBranches {
					for subNode := range subBranch.endNodes {
						if subNode == END {
							continue
						}
						m[subNode]--
					}
				}
				m[node] = -1
			}
		}
	}

	var loopStarts []string
	for k, v := range m {
		if v > 0 {
			loopStarts = append(loopStarts, k)
		}
	}
	if len(loopStarts) > 0 {
		return fmt.Errorf("%w: %s", DAGInvalidLoopErr, formatLoops(findLoops(loopStarts, chanSubscribeTo)))
	}
	return nil
}

var DAGInvalidLoopErr = errors.New("DAG is invalid, has loop")

func findLoops(startNodes []string, chanCalls map[string]*chanCall) [][]string {
	controlSuccessors := map[string][]string{}
	for node, ch := range chanCalls {
		controlSuccessors[node] = append(controlSuccessors[node], ch.controls...)
		for _, b := range ch.writeToBranches {
			for end := range b.endNodes {
				controlSuccessors[node] = append(controlSuccessors[node], end)
			}
		}
	}

	visited := map[string]bool{}
	var dfs func(path []string) [][]string
	dfs = func(path []string) [][]string {
		var ret [][]string
		pathEnd := path[len(path)-1]
		successors, ok := controlSuccessors[pathEnd]
		if !ok {
			return nil
		}
		for _, successor := range successors {
			visited[successor] = true

			if successor == END {
				continue
			}

			var looped bool
			for i, node := range path {
				if node == successor {
					ret = append(ret, append(path[i:], successor))
					looped = true
					break
				}
			}
			if looped {
				continue
			}

			ret = append(ret, dfs(append(path, successor))...)
		}
		return ret
	}

	var ret [][]string
	for _, node := range startNodes {
		if !visited[node] {
			ret = append(ret, dfs([]string{node})...)
		}
	}
	return ret
}

func formatLoops(loops [][]string) string {
	sb := strings.Builder{}
	for _, loop := range loops {
		if len(loop) == 0 {
			continue
		}
		sb.WriteString("[")
		sb.WriteString(loop[0])
		for i := 1; i < len(loop); i++ {
			sb.WriteString("->")
			sb.WriteString(loop[i])
		}
		sb.WriteString("]")
	}
	return sb.String()
}
