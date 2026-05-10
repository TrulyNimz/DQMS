package evaluator_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/dqms/priority-engine/internal/evaluator"
	"github.com/dqms/priority-engine/internal/model"
)

func rules(rs ...model.Rule) json.RawMessage {
	b, _ := json.Marshal(rs)
	return b
}

func TestEvaluator_ExactMatch(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{
		MaxScore: 99999,
		Rules: rules(model.Rule{
			Kind: model.RuleKindExactMatch, Field: "triageLevel",
			Value: float64(1), Bonus: 10000, Priority: 1,
		}),
	}
	out, err := ev.Evaluate(ruleSet, model.ScoreInput{
		Metadata: map[string]interface{}{"triageLevel": float64(1)},
		JoinedAt: time.Now(),
	})
	if err != nil { t.Fatal(err) }
	if out.Score != 10000 { t.Errorf("expected 10000, got %f", out.Score) }
	if len(out.AppliedRules) != 1 { t.Errorf("expected 1 applied rule, got %d", len(out.AppliedRules)) }
}

func TestEvaluator_ExactMatch_NoMatch(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{MaxScore: 99999, Rules: rules(model.Rule{
		Kind: model.RuleKindExactMatch, Field: "triageLevel", Value: float64(1), Bonus: 10000, Priority: 1,
	})}
	out, _ := ev.Evaluate(ruleSet, model.ScoreInput{Metadata: map[string]interface{}{"triageLevel": float64(3)}, JoinedAt: time.Now()})
	if out.Score != 0 { t.Errorf("expected 0, got %f", out.Score) }
}

func TestEvaluator_BoolFlag(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{MaxScore: 99999, Rules: rules(model.Rule{Kind: model.RuleKindBoolFlag, Field: "isElderly", Bonus: 200, Priority: 1})}
	out, _ := ev.Evaluate(ruleSet, model.ScoreInput{Metadata: map[string]interface{}{"isElderly": true}, JoinedAt: time.Now()})
	if out.Score != 200 { t.Errorf("expected 200, got %f", out.Score) }
}

func TestEvaluator_Threshold(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{MaxScore: 99999, Rules: rules(model.Rule{
		Kind: model.RuleKindThreshold, Field: "minutesToDeparture", Threshold: 45, Bonus: 8000, Priority: 1,
	})}
	out, _ := ev.Evaluate(ruleSet, model.ScoreInput{Metadata: map[string]interface{}{"minutesToDeparture": float64(30)}, JoinedAt: time.Now()})
	if out.Score != 8000 { t.Errorf("expected 8000, got %f", out.Score) }
	out, _ = ev.Evaluate(ruleSet, model.ScoreInput{Metadata: map[string]interface{}{"minutesToDeparture": float64(60)}, JoinedAt: time.Now()})
	if out.Score != 0 { t.Errorf("expected 0, got %f", out.Score) }
}

func TestEvaluator_Range(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{
		MaxScore: 99999,
		Rules: rules(model.Rule{
			Kind: model.RuleKindRange, Field: "age",
			Min: 65, Max: 120, Bonus: 200, Priority: 1,
		}),
	}
	// within range → bonus
	out, _ := ev.Evaluate(ruleSet, model.ScoreInput{
		Metadata: map[string]interface{}{"age": float64(70)},
		JoinedAt: time.Now(),
	})
	if out.Score != 200 {
		t.Errorf("expected 200, got %f", out.Score)
	}
	// outside range → no bonus
	out, _ = ev.Evaluate(ruleSet, model.ScoreInput{
		Metadata: map[string]interface{}{"age": float64(30)},
		JoinedAt: time.Now(),
	})
	if out.Score != 0 {
		t.Errorf("expected 0 for out-of-range, got %f", out.Score)
	}
}

func TestEvaluator_TimeDecay(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{MaxScore: 99999, Rules: rules(model.Rule{Kind: model.RuleKindTimeDecay, Multiplier: 10, Priority: 1})}
	out, _ := ev.Evaluate(ruleSet, model.ScoreInput{Metadata: map[string]interface{}{}, JoinedAt: time.Now().Add(-6 * time.Minute)})
	if out.Score < 59 || out.Score > 61 { t.Errorf("expected ~60, got %f", out.Score) }
}

func TestEvaluator_MaxScore_Capped(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{MaxScore: 500, Rules: rules(model.Rule{Kind: model.RuleKindExactMatch, Field: "triageLevel", Value: float64(1), Bonus: 10000, Priority: 1})}
	out, _ := ev.Evaluate(ruleSet, model.ScoreInput{Metadata: map[string]interface{}{"triageLevel": float64(1)}, JoinedAt: time.Now()})
	if out.Score != 500 { t.Errorf("expected 500 (capped), got %f", out.Score) }
}

func TestEvaluator_Penalty(t *testing.T) {
	ev := evaluator.New()
	ruleSet := &model.RuleSet{MaxScore: 99999, Rules: rules(
		model.Rule{Kind: model.RuleKindExactMatch, Field: "seg", Value: "PREMIUM", Bonus: 4000, Priority: 1},
		model.Rule{Kind: model.RuleKindPenalty, Field: "noShowHistory", Bonus: 500, Priority: 2},
	)}
	out, _ := ev.Evaluate(ruleSet, model.ScoreInput{Metadata: map[string]interface{}{"seg": "PREMIUM", "noShowHistory": true}, JoinedAt: time.Now()})
	if out.Score != 3500 { t.Errorf("expected 3500 (4000-500), got %f", out.Score) }
}
