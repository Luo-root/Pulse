package pulse

import (
	"time"

	flow "github.com/Luo-root/pulse/core/flow"
)

type keyRef = flow.KeyRef

// Aspect 指向 [flow.Aspect]。
type Aspect = flow.Aspect

// CheckpointKey 指向 [flow.CheckpointKey]。
type CheckpointKey = flow.CheckpointKey

// CheckpointNode 指向 [flow.CheckpointNode]。
type CheckpointNode = flow.CheckpointNode

// CheckpointOutput 指向 [flow.CheckpointOutput]。
type CheckpointOutput = flow.CheckpointOutput

// NodeCheckpoint 指向 [flow.NodeCheckpoint]。
type NodeCheckpoint = flow.NodeCheckpoint

// CheckpointAttemptRequest 指向 [flow.CheckpointAttemptRequest]。
type CheckpointAttemptRequest = flow.CheckpointAttemptRequest

// CheckpointAttempt 指向 [flow.CheckpointAttempt]。
type CheckpointAttempt = flow.CheckpointAttempt

// CheckpointCommit 指向 [flow.CheckpointCommit]。
type CheckpointCommit = flow.CheckpointCommit

// CheckpointChild 指向 [flow.CheckpointChild]。
type CheckpointChild = flow.CheckpointChild

// CheckpointBinding 指向 [flow.CheckpointBinding]。
type CheckpointBinding = flow.CheckpointBinding

// CheckpointHooks 指向 [flow.CheckpointHooks]。
type CheckpointHooks = flow.CheckpointHooks

// CheckpointPort 指向 [flow.CheckpointPort]。
type CheckpointPort = flow.CheckpointPort

// CheckpointStreamID 指向 [flow.CheckpointStreamID]。
type CheckpointStreamID = flow.CheckpointStreamID

// CheckpointStreamSource 指向 [flow.CheckpointStreamSource]。
type CheckpointStreamSource = flow.CheckpointStreamSource

// CheckpointStreamDescriptor 指向 [flow.CheckpointStreamDescriptor]。
type CheckpointStreamDescriptor = flow.CheckpointStreamDescriptor

// CheckpointStreamMessage 指向 [flow.CheckpointStreamMessage]。
type CheckpointStreamMessage = flow.CheckpointStreamMessage

// CheckpointStreamRecord 指向 [flow.CheckpointStreamRecord]。
type CheckpointStreamRecord = flow.CheckpointStreamRecord

// CheckpointStreamOpen 指向 [flow.CheckpointStreamOpen]。
type CheckpointStreamOpen = flow.CheckpointStreamOpen

// CheckpointStreamAppend 指向 [flow.CheckpointStreamAppend]。
type CheckpointStreamAppend = flow.CheckpointStreamAppend

// CheckpointStreamAcknowledgement 指向 [flow.CheckpointStreamAcknowledgement]。
type CheckpointStreamAcknowledgement = flow.CheckpointStreamAcknowledgement

// CheckpointState 指向 [flow.CheckpointState]。
type CheckpointState = flow.CheckpointState

// CheckpointMessageAttemptRequest 指向 [flow.CheckpointMessageAttemptRequest]。
type CheckpointMessageAttemptRequest = flow.CheckpointMessageAttemptRequest

// CheckpointMessageAttempt 指向 [flow.CheckpointMessageAttempt]。
type CheckpointMessageAttempt = flow.CheckpointMessageAttempt

// CheckpointMessageCommit 指向 [flow.CheckpointMessageCommit]。
type CheckpointMessageCommit = flow.CheckpointMessageCommit

// CheckpointStreamFinish 指向 [flow.CheckpointStreamFinish]。
type CheckpointStreamFinish = flow.CheckpointStreamFinish

// CheckpointStreamHooks 指向 [flow.CheckpointStreamHooks]。
type CheckpointStreamHooks = flow.CheckpointStreamHooks

// StreamPosition 指向 [flow.StreamPosition]。
type StreamPosition = flow.StreamPosition

// Execution 指向 [flow.Execution]。
type Execution = flow.Execution

// ExecOption 指向 [flow.ExecOption]。
type ExecOption = flow.ExecOption

// Graph 指向 [flow.Graph]。
type Graph = flow.Graph

// Option 指向 [flow.Option]。
type Option = flow.Option

// ValidationReport 指向 [flow.ValidationReport]。
type ValidationReport = flow.ValidationReport

// StreamSubscription 指向 [flow.StreamSubscription]。
type StreamSubscription[T any] = flow.StreamSubscription[T]

// Inputs 指向 [flow.Inputs]。
type Inputs = flow.Inputs

// Key 指向 [flow.Key]。
type Key[T any] = flow.Key[T]

// Port 指向 [flow.Port]。
type Port = flow.Port

// RunFunc 指向 [flow.RunFunc]。
type RunFunc = flow.RunFunc

// Registry 指向 [flow.Registry]。
type Registry = flow.Registry

// NameType 指向 [flow.NameType]。
type NameType = flow.NameType

// Delivery 指向 [flow.Delivery]。
type Delivery[T any] = flow.Delivery[T]

// StreamTerminal 指向 [flow.StreamTerminal]。
type StreamTerminal = flow.StreamTerminal

// StreamSnapshot 指向 [flow.StreamSnapshot]。
type StreamSnapshot = flow.StreamSnapshot

// Stream 指向 [flow.Stream]。
type Stream[T any] = flow.Stream[T]

// StreamWriter 指向 [flow.StreamWriter]。
type StreamWriter[T any] = flow.StreamWriter[T]

// MermaidOption 指向 [flow.MermaidOption]。
type MermaidOption = flow.MermaidOption

// Node 指向 [flow.Node]。
type Node = flow.Node

// RunCtx 指向 [flow.RunCtx]。
type RunCtx = flow.RunCtx

// NodeFinishReason 指向 [flow.NodeFinishReason]。
type NodeFinishReason = flow.NodeFinishReason

// Observer 指向 [flow.Observer]。
type Observer = flow.Observer

// Site 指向 [flow.Site]。
type Site = flow.Site

// ObserverFunc 指向 [flow.ObserverFunc]。
type ObserverFunc = flow.ObserverFunc

// MultiObserver 指向 [flow.MultiObserver]。
type MultiObserver = flow.MultiObserver

// AspectObserver 指向 [flow.AspectObserver]。
type AspectObserver = flow.AspectObserver

// AspectKind 指向 [flow.AspectKind]。
type AspectKind = flow.AspectKind

// AspectPhase 指向 [flow.AspectPhase]。
type AspectPhase = flow.AspectPhase

// AttemptOrigin 指向 [flow.AttemptOrigin]。
type AttemptOrigin = flow.AttemptOrigin

// AspectEvent 指向 [flow.AspectEvent]。
type AspectEvent = flow.AspectEvent

// GraphStatus 指向 [flow.GraphStatus]。
type GraphStatus = flow.GraphStatus

// NodeStatus 指向 [flow.NodeStatus]。
type NodeStatus = flow.NodeStatus

// SlotState 指向 [flow.SlotState]。
type SlotState = flow.SlotState

// GraphState 指向 [flow.GraphState]。
type GraphState = flow.GraphState

// KeyState 指向 [flow.KeyState]。
type KeyState = flow.KeyState

// NodeState 指向 [flow.NodeState]。
type NodeState = flow.NodeState

// Snapshot 指向 [flow.Snapshot]。
type Snapshot = flow.Snapshot

// StreamOption 指向 [flow.StreamOption]。
type StreamOption = flow.StreamOption

// MessageOption 指向 [flow.MessageOption]。
type MessageOption = flow.MessageOption

// SubBind 指向 [flow.SubBind]。
type SubBind = flow.SubBind

// BatchItem 指向 [flow.BatchItem]。
type BatchItem[T any] = flow.BatchItem[T]

// Batch 指向 [flow.Batch]。
type Batch[T any] = flow.Batch[T]

// SourceKind 指向 [flow.SourceKind]。
type SourceKind = flow.SourceKind

// Source 指向 [flow.Source]。
type Source = flow.Source

// KeyShape 指向 [flow.KeyShape]。
type KeyShape = flow.KeyShape

// GraphShape 指向 [flow.GraphShape]。
type GraphShape = flow.GraphShape

// NodeShape 指向 [flow.NodeShape]。
type NodeShape = flow.NodeShape

// BindShape 指向 [flow.BindShape]。
type BindShape = flow.BindShape

// EdgeShape 指向 [flow.EdgeShape]。
type EdgeShape = flow.EdgeShape

// Topology 指向 [flow.Topology]。
type Topology = flow.Topology

const (
	// StreamCompleted 见 [flow.StreamCompleted]。
	StreamCompleted = flow.StreamCompleted

	// StreamFailed 见 [flow.StreamFailed]。
	StreamFailed = flow.StreamFailed

	// StreamCanceled 见 [flow.StreamCanceled]。
	StreamCanceled = flow.StreamCanceled

	// StreamStopped 见 [flow.StreamStopped]。
	StreamStopped = flow.StreamStopped

	// NodeCompleted 见 [flow.NodeCompleted]。
	NodeCompleted = flow.NodeCompleted

	// NodeSkipped 见 [flow.NodeSkipped]。
	NodeSkipped = flow.NodeSkipped

	// NodeFailed 见 [flow.NodeFailed]。
	NodeFailed = flow.NodeFailed

	// NodeCanceled 见 [flow.NodeCanceled]。
	NodeCanceled = flow.NodeCanceled

	// AttrNode 见 [flow.AttrNode]。
	AttrNode = flow.AttrNode

	// AttrGraph 见 [flow.AttrGraph]。
	AttrGraph = flow.AttrGraph

	// AttrPath 见 [flow.AttrPath]。
	AttrPath = flow.AttrPath

	// AttrExecution 见 [flow.AttrExecution]。
	AttrExecution = flow.AttrExecution

	// AspectRetry 见 [flow.AspectRetry]。
	AspectRetry = flow.AspectRetry

	// AspectTimeout 见 [flow.AspectTimeout]。
	AspectTimeout = flow.AspectTimeout

	// AspectCustom 见 [flow.AspectCustom]。
	AspectCustom = flow.AspectCustom

	// AspectStarted 见 [flow.AspectStarted]。
	AspectStarted = flow.AspectStarted

	// AspectFinished 见 [flow.AspectFinished]。
	AspectFinished = flow.AspectFinished

	// AspectAttemptStarted 见 [flow.AspectAttemptStarted]。
	AspectAttemptStarted = flow.AspectAttemptStarted

	// AspectAttemptFinished 见 [flow.AspectAttemptFinished]。
	AspectAttemptFinished = flow.AspectAttemptFinished

	// AspectRetrying 见 [flow.AspectRetrying]。
	AspectRetrying = flow.AspectRetrying

	// AspectBackoffStarted 见 [flow.AspectBackoffStarted]。
	AspectBackoffStarted = flow.AspectBackoffStarted

	// AspectBackoffFinished 见 [flow.AspectBackoffFinished]。
	AspectBackoffFinished = flow.AspectBackoffFinished

	// AspectDeadline 见 [flow.AspectDeadline]。
	AspectDeadline = flow.AspectDeadline

	// AttemptNew 见 [flow.AttemptNew]。
	AttemptNew = flow.AttemptNew

	// AttemptResumed 见 [flow.AttemptResumed]。
	AttemptResumed = flow.AttemptResumed

	// AttemptUnknown 见 [flow.AttemptUnknown]。
	AttemptUnknown = flow.AttemptUnknown

	// AttrAspect 见 [flow.AttrAspect]。
	AttrAspect = flow.AttrAspect

	// AttrAspectName 见 [flow.AttrAspectName]。
	AttrAspectName = flow.AttrAspectName

	// AttrBoundary 见 [flow.AttrBoundary]。
	AttrBoundary = flow.AttrBoundary

	// AttrParentBoundary 见 [flow.AttrParentBoundary]。
	AttrParentBoundary = flow.AttrParentBoundary

	// AttrParentAttempt 见 [flow.AttrParentAttempt]。
	AttrParentAttempt = flow.AttrParentAttempt

	// AttrAttempt 见 [flow.AttrAttempt]。
	AttrAttempt = flow.AttrAttempt

	// AttrAttemptLimit 见 [flow.AttrAttemptLimit]。
	AttrAttemptLimit = flow.AttrAttemptLimit

	// AttrAttemptOrigin 见 [flow.AttrAttemptOrigin]。
	AttrAttemptOrigin = flow.AttrAttemptOrigin

	// AttrAttemptScope 见 [flow.AttrAttemptScope]。
	AttrAttemptScope = flow.AttrAttemptScope

	// AttrParentScope 见 [flow.AttrParentScope]。
	AttrParentScope = flow.AttrParentScope

	// AttrAspectPhase 见 [flow.AttrAspectPhase]。
	AttrAspectPhase = flow.AttrAspectPhase

	// AttrRetryDelay 见 [flow.AttrRetryDelay]。
	AttrRetryDelay = flow.AttrRetryDelay

	// AttrTimeout 见 [flow.AttrTimeout]。
	AttrTimeout = flow.AttrTimeout

	// GraphStatusPending 见 [flow.GraphStatusPending]。
	GraphStatusPending = flow.GraphStatusPending

	// GraphStatusRunning 见 [flow.GraphStatusRunning]。
	GraphStatusRunning = flow.GraphStatusRunning

	// GraphStatusCompleted 见 [flow.GraphStatusCompleted]。
	GraphStatusCompleted = flow.GraphStatusCompleted

	// GraphStatusFailed 见 [flow.GraphStatusFailed]。
	GraphStatusFailed = flow.GraphStatusFailed

	// GraphStatusCanceled 见 [flow.GraphStatusCanceled]。
	GraphStatusCanceled = flow.GraphStatusCanceled

	// NodeStatusPending 见 [flow.NodeStatusPending]。
	NodeStatusPending = flow.NodeStatusPending

	// NodeStatusWaiting 见 [flow.NodeStatusWaiting]。
	NodeStatusWaiting = flow.NodeStatusWaiting

	// NodeStatusRunning 见 [flow.NodeStatusRunning]。
	NodeStatusRunning = flow.NodeStatusRunning

	// NodeStatusCompleted 见 [flow.NodeStatusCompleted]。
	NodeStatusCompleted = flow.NodeStatusCompleted

	// NodeStatusSkipped 见 [flow.NodeStatusSkipped]。
	NodeStatusSkipped = flow.NodeStatusSkipped

	// NodeStatusFailed 见 [flow.NodeStatusFailed]。
	NodeStatusFailed = flow.NodeStatusFailed

	// NodeStatusCanceled 见 [flow.NodeStatusCanceled]。
	NodeStatusCanceled = flow.NodeStatusCanceled

	// SlotStatePending 见 [flow.SlotStatePending]。
	SlotStatePending = flow.SlotStatePending

	// SlotStateReady 见 [flow.SlotStateReady]。
	SlotStateReady = flow.SlotStateReady

	// SlotStateSkipped 见 [flow.SlotStateSkipped]。
	SlotStateSkipped = flow.SlotStateSkipped

	// SourceNone 见 [flow.SourceNone]。
	SourceNone = flow.SourceNone

	// SourceInput 见 [flow.SourceInput]。
	SourceInput = flow.SourceInput

	// SourceNode 见 [flow.SourceNode]。
	SourceNode = flow.SourceNode
)

// Timeout 调用 [flow.Timeout]。
func Timeout(d time.Duration) Aspect {
	return flow.Timeout(d)
}

// Retry 调用 [flow.Retry]。
func Retry(attempts int, delay time.Duration) Aspect {
	return flow.Retry(attempts, delay)
}

// WithExecCheckpoint 调用 [flow.WithExecCheckpoint]。
func WithExecCheckpoint(scope string, hooks CheckpointHooks) ExecOption {
	return flow.WithExecCheckpoint(scope, hooks)
}

// WithStreamSource 调用 [flow.WithStreamSource]。
func WithStreamSource(id string, resumable bool) StreamOption {
	return flow.WithStreamSource(id, resumable)
}

// GetMessageState 调用 [flow.GetMessageState]。
func GetMessageState[T any](rc *RunCtx, name string) (value T, present bool, err error) {
	return flow.GetMessageState[T](rc, name)
}

// SetMessageState 调用 [flow.SetMessageState]。
func SetMessageState[T any](rc *RunCtx, name string, value T) error {
	return flow.SetMessageState[T](rc, name, value)
}

// WithExecObserver 调用 [flow.WithExecObserver]。
func WithExecObserver(o Observer) ExecOption {
	return flow.WithExecObserver(o)
}

// WithExecMaxRunning 调用 [flow.WithExecMaxRunning]。
func WithExecMaxRunning(n int) ExecOption {
	return flow.WithExecMaxRunning(n)
}

// WithExecAspects 调用 [flow.WithExecAspects]。
func WithExecAspects(as ...Aspect) ExecOption {
	return flow.WithExecAspects(as...)
}

// WithMaxRunning 调用 [flow.WithMaxRunning]。
func WithMaxRunning(n int) Option {
	return flow.WithMaxRunning(n)
}

// WithAspects 调用 [flow.WithAspects]。
func WithAspects(as ...Aspect) Option {
	return flow.WithAspects(as...)
}

// WithoutAspects 调用 [flow.WithoutAspects]。
func WithoutAspects() Option {
	return flow.WithoutAspects()
}

// New 调用 [flow.New]。
func New(graphID, description string, opts ...Option) (*Graph, error) {
	return flow.New(graphID, description, opts...)
}

// SubscribeStream 调用 [flow.SubscribeStream]。
func SubscribeStream[T any](e *Execution, key Key[Stream[T]]) (*StreamSubscription[T], error) {
	return flow.SubscribeStream[T](e, key)
}

// Seed 调用 [flow.Seed]。
func Seed[T any](in *Inputs, k Key[T], v T) error {
	return flow.Seed[T](in, k, v)
}

// SkipSeed 调用 [flow.SkipSeed]。
func SkipSeed[T any](in *Inputs, k Key[T]) error {
	return flow.SkipSeed[T](in, k)
}

// SeedByName 调用 [flow.SeedByName]。
func SeedByName(in *Inputs, r *Registry, name, typeTag string, v any) error {
	return flow.SeedByName(in, r, name, typeTag, v)
}

// SkipSeedByName 调用 [flow.SkipSeedByName]。
func SkipSeedByName(in *Inputs, r *Registry, name, typeTag string) error {
	return flow.SkipSeedByName(in, r, name, typeTag)
}

// NewKey 调用 [flow.NewKey]。
func NewKey[T any](name string) Key[T] {
	return flow.NewKey[T](name)
}

// NewPort 调用 [flow.NewPort]。
func NewPort[T any](k Key[T]) Port {
	return flow.NewPort[T](k)
}

// PortRef 调用 [flow.PortRef]。
func PortRef(ref keyRef) Port {
	return flow.PortRef(ref)
}

// NewRegistry 调用 [flow.NewRegistry]。
func NewRegistry() *Registry {
	return flow.NewRegistry()
}

// RegisterKey 调用 [flow.RegisterKey]。
func RegisterKey[T any](r *Registry, k Key[T]) error {
	return flow.RegisterKey[T](r, k)
}

// MustRegisterKey 调用 [flow.MustRegisterKey]。
func MustRegisterKey[T any](r *Registry, k Key[T]) {
	flow.MustRegisterKey[T](r, k)
}

// OpenStream 调用 [flow.OpenStream]。
func OpenStream[T any](rc *RunCtx, key Key[Stream[T]], opts ...StreamOption) (*StreamWriter[T], error) {
	return flow.OpenStream[T](rc, key, opts...)
}

// WithMermaidSnapshot 调用 [flow.WithMermaidSnapshot]。
func WithMermaidSnapshot(s *Snapshot) MermaidOption {
	return flow.WithMermaidSnapshot(s)
}

// Requires 调用 [flow.Requires]。
func Requires[T any](keys ...Key[T]) []keyRef {
	return flow.Requires[T](keys...)
}

// Provides 调用 [flow.Provides]。
func Provides[T any](keys ...Key[T]) []keyRef {
	return flow.Provides[T](keys...)
}

// Deps 调用 [flow.Deps]。
func Deps(groups ...[]keyRef) []keyRef {
	return flow.Deps(groups...)
}

// NewNode 调用 [flow.NewNode]。
func NewNode(id, description string, requires, provides []keyRef, run func(*RunCtx) error, aspects ...Aspect) *Node {
	return flow.NewNode(id, description, requires, provides, run, aspects...)
}

// Get 调用 [flow.Get]。
func Get[T any](rc *RunCtx, k Key[T]) (T, error) {
	return flow.Get[T](rc, k)
}

// TryGet 调用 [flow.TryGet]。
func TryGet[T any](rc *RunCtx, k Key[T]) (v T, ok bool, skipped bool, err error) {
	return flow.TryGet[T](rc, k)
}

// Set 调用 [flow.Set]。
func Set[T any](rc *RunCtx, k Key[T], v T) error {
	return flow.Set[T](rc, k, v)
}

// Skip 调用 [flow.Skip]。
func Skip[T any](rc *RunCtx, k Key[T]) error {
	return flow.Skip[T](rc, k)
}

// WaitAll 调用 [flow.WaitAll]。
func WaitAll(rc *RunCtx, keys ...keyRef) error {
	return flow.WaitAll(rc, keys...)
}

// WithObserver 调用 [flow.WithObserver]。
func WithObserver(o Observer) Option {
	return flow.WithObserver(o)
}

// NamedAspect 调用 [flow.NamedAspect]。
func NamedAspect(name string, aspect Aspect) Aspect {
	return flow.NamedAspect(name, aspect)
}

// ReadOutput 调用 [flow.ReadOutput]。
func ReadOutput[T any](e *Execution, k Key[T]) (value T, state SlotState, err error) {
	return flow.ReadOutput[T](e, k)
}

// WithStreamAspects 调用 [flow.WithStreamAspects]。
func WithStreamAspects(aspects ...Aspect) StreamOption {
	return flow.WithStreamAspects(aspects...)
}

// WithBuffer 调用 [flow.WithBuffer]。
func WithBuffer(n int) StreamOption {
	return flow.WithBuffer(n)
}

// Produce 调用 [flow.Produce]。
func Produce[T any](g *Graph, id, description string, out Key[<-chan T],
	fn func(rc *RunCtx, send func(T) error) error, opts ...StreamOption) error {
	return flow.Produce[T](g, id, description, out, fn, opts...)
}

// Consume 调用 [flow.Consume]。
func Consume[T any](g *Graph, id, description string, in Key[<-chan T],
	fn func(rc *RunCtx, v T) error, opts ...StreamOption) error {
	return flow.Consume[T](g, id, description, in, fn, opts...)
}

// Tee 调用 [flow.Tee]。
func Tee[T any](g *Graph, id, description string, in Key[<-chan T], outs []Key[<-chan T],
	opts ...StreamOption) error {
	return flow.Tee[T](g, id, description, in, outs, opts...)
}

// WithMessageRetry 调用 [flow.WithMessageRetry]。
func WithMessageRetry(attempts int, delay time.Duration) MessageOption {
	return flow.WithMessageRetry(attempts, delay)
}

// WithMessageLimit 调用 [flow.WithMessageLimit]。
func WithMessageLimit(n int) MessageOption {
	return flow.WithMessageLimit(n)
}

// HandleMessage 调用 [flow.HandleMessage]。
func HandleMessage[T any](rc *RunCtx, delivery Delivery[T], fn func(*RunCtx, T) error, opts ...MessageOption) (err error) {
	return flow.HandleMessage[T](rc, delivery, fn, opts...)
}

// WithMessageHandling 调用 [flow.WithMessageHandling]。
func WithMessageHandling(opts ...MessageOption) StreamOption {
	return flow.WithMessageHandling(opts...)
}

// ProduceStream 调用 [flow.ProduceStream]。
func ProduceStream[T any](g *Graph, id, description string, out Key[Stream[T]],
	fn func(*RunCtx, *StreamWriter[T]) error, opts ...StreamOption) error {
	return flow.ProduceStream[T](g, id, description, out, fn, opts...)
}

// ConsumeStream 调用 [flow.ConsumeStream]。
func ConsumeStream[T any](g *Graph, id, description string, in Key[Stream[T]],
	fn func(*RunCtx, T) error, opts ...StreamOption) error {
	return flow.ConsumeStream[T](g, id, description, in, fn, opts...)
}

// TeeStream 调用 [flow.TeeStream]。
func TeeStream[T any](g *Graph, id, description string, in Key[Stream[T]], outs []Key[Stream[T]],
	opts ...StreamOption) error {
	return flow.TeeStream[T](g, id, description, in, outs, opts...)
}

// Sub 调用 [flow.Sub]。
func Sub(g *Graph, id, description string, binds []SubBind, child *Graph, aspects ...Aspect) error {
	return flow.Sub(g, id, description, binds, child, aspects...)
}

// Fix 调用 [flow.Fix]。
func Fix[T any](child Key[T], v T) SubBind {
	return flow.Fix[T](child, v)
}

// FixSkip 调用 [flow.FixSkip]。
func FixSkip[T any](child Key[T]) SubBind {
	return flow.FixSkip[T](child)
}

// FixByName 调用 [flow.FixByName]。
func FixByName(reg *Registry, name, typeTag string, v any) (SubBind, error) {
	return flow.FixByName(reg, name, typeTag, v)
}

// FixSkipByName 调用 [flow.FixSkipByName]。
func FixSkipByName(reg *Registry, name, typeTag string) (SubBind, error) {
	return flow.FixSkipByName(reg, name, typeTag)
}

// In 调用 [flow.In]。
func In[T any](parent, child Key[T]) SubBind {
	return flow.In[T](parent, child)
}

// Out 调用 [flow.Out]。
func Out[T any](child, parent Key[T]) SubBind {
	return flow.Out[T](child, parent)
}

// InRef 调用 [flow.InRef]。
func InRef(parent, child keyRef) SubBind {
	return flow.InRef(parent, child)
}

// OutRef 调用 [flow.OutRef]。
func OutRef(child, parent keyRef) SubBind {
	return flow.OutRef(child, parent)
}

// Keys 调用 [flow.Keys]。
func Keys[T any](ks ...Key[T]) []Key[T] {
	return flow.Keys[T](ks...)
}

// Join 调用 [flow.Join]。
func Join[T, O any](g *Graph, id, description string, ins []Key[T], out Key[O],
	fn func(rc *RunCtx, b Batch[T]) (O, error), aspects ...Aspect) error {
	return flow.Join[T, O](g, id, description, ins, out, fn, aspects...)
}

// FanOut 调用 [flow.FanOut]。
func FanOut[I, O any](g *Graph, id, description string, in Key[I], outs []Key[O],
	fn func(rc *RunCtx, shard int, in I) (O, error), aspects ...Aspect) error {
	return flow.FanOut[I, O](g, id, description, in, outs, fn, aspects...)
}

// Only 调用 [flow.Only]。
func Only[T any](rc *RunCtx, k Key[T], v T) error {
	return flow.Only[T](rc, k, v)
}
