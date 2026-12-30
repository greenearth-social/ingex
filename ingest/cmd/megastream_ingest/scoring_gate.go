package main

import (
	"context"

	"github.com/elastic/go-elasticsearch/v9"
	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/did"
	"github.com/greenearth/ingest/internal/perspective"
)

// scoringGate is what differs between the scorers' index-mapping gates.
type scoringGate struct {
	name     string // for log lines
	metric   string // 1 while the gate is open
	required map[string]string
	backfill string // the command that recovers posts left unscored
}

var (
	perspectiveGate = scoringGate{
		name:     "Perspective",
		metric:   "perspective.index_gate.ready",
		required: perspective.RequiredIndexFields,
		backfill: "cmd/backfill_perspective",
	}
	didGate = scoringGate{
		name:     "DiD",
		metric:   "did.index_gate.ready_gauge",
		required: did.RequiredIndexFields,
		backfill: "cmd/backfill_did",
	}
)

// gatedScorer is the part of a batch scorer its mapping gate needs.
type gatedScorer interface {
	IndexReady() bool
	SetIndexReady(ready bool)
}

// refreshScoringGate opens or closes a scorer's mapping gate for index.
//
// TODO(greenearth-social/ingex#510): delete this along with the rest of the
// gate once no posts index in the retention window predates the template.
//
// Called on the same ticker as EnsureIndex, so a deploy landing mid-period
// runs unscored and starts scoring by itself once the next period index is
// created from the current template. Logs only on transition: this runs every
// minute, and the closed state can legitimately persist for a whole period.
//
// A failed check leaves the gate where it was. A transient Elasticsearch error
// should not stop scoring that is already running, nor start scoring whose
// safety has not been established.
func refreshScoringGate(
	ctx context.Context,
	esClient *elasticsearch.Client,
	scorer gatedScorer,
	gate scoringGate,
	index string,
	logger *common.IngestLogger,
) {
	fields := make([]string, 0, len(gate.required))
	for field := range gate.required {
		fields = append(fields, field)
	}

	types, err := common.FieldMappingTypes(ctx, esClient, index, fields)
	if err != nil {
		logger.Error("%s mapping check on %s failed, leaving scoring %s: %v",
			gate.name, index, gateState(scorer.IndexReady()), err)
		return
	}

	ready, reason := common.MappingSatisfies(types, gate.required)
	was := scorer.IndexReady()
	scorer.SetIndexReady(ready)

	// A 0/1 gauge rather than a log line is what to alert on: the closed state
	// is legitimate for a whole period after a mid-period deploy, but closed
	// for longer than that means the template never landed.
	gauge := 0.0
	if ready {
		gauge = 1.0
	}
	logger.Metric(gate.metric, gauge)

	if ready == was {
		return
	}
	if ready {
		logger.Info("%s scoring enabled for %s: the index maps the score fields", gate.name, index)
		return
	}
	// Info, not Error: for a deploy that lands mid-period this is the expected
	// state and it clears itself at the boundary. The metric staying 0 past
	// that is the real signal.
	logger.Info("%s scoring suspended: %s does not map the score fields (%s). "+
		"Posts are indexed without its scores; deploy the posts index template, "+
		"and this clears when the next period index is created. Recover the gap with %s.",
		gate.name, index, reason, gate.backfill)
}

func gateState(open bool) string {
	if open {
		return "enabled"
	}
	return "disabled"
}
