package jobs

import "github.com/google/uuid"

// ProcessAggregateEventArgs is the River job payload inserted atomically with each ingested event.
type ProcessAggregateEventArgs struct {
	TenantID      uuid.UUID `json:"tenant_id"`
	EventID       uuid.UUID `json:"event_id"`
	AggregateType string    `json:"aggregate_type"`
	AggregateID   string    `json:"aggregate_id"`
	AggSeq        int64     `json:"agg_seq"`
	LedgerSeq     int64     `json:"ledger_seq"`
	TraceID       string    `json:"trace_id,omitempty"`
}

// Kind identifies the River job kind for live aggregate event projection.
func (ProcessAggregateEventArgs) Kind() string {
	return "syncit.process_aggregate_event"
}

// DispatchWorkflowStepArgs schedules asynchronous execution of a durable workflow step.
type DispatchWorkflowStepArgs struct {
	TenantID    uuid.UUID `json:"tenant_id"`
	ExecutionID uuid.UUID `json:"execution_id"`
	ActionKind  string    `json:"action_kind"`
	TargetURL   string    `json:"target_url"`
	TraceID     string    `json:"trace_id,omitempty"`
}

// Kind identifies the River job kind for durable workflow step dispatch.
func (DispatchWorkflowStepArgs) Kind() string {
	return "syncit.dispatch_workflow_step"
}
