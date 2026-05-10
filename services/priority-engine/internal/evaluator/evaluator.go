package evaluator

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/dqms/priority-engine/internal/model"
)

type Evaluator struct{}

func New() *Evaluator { return &Evaluator{} }

func (e *Evaluator) Evaluate(rs *model.RuleSet, input model.ScoreInput) (model.ScoreOutput, error) {
	var rules []model.Rule
	if err := json.Unmarshal(rs.Rules, &rules); err != nil {
		return model.ScoreOutput{}, fmt.Errorf("parsing rules: %w", err)
	}
	sort.Slice(rules, func(i, j int) bool { return rules[i].Priority < rules[j].Priority })

	var score float64
	var applied []string

	for _, r := range rules {
		bonus, ok := applyRule(r, input)
		if !ok {
			continue
		}
		score += bonus
		applied = append(applied, fmt.Sprintf("%s:%s:%+.0f", r.Kind, r.Field, bonus))
	}

	if score > rs.MaxScore {
		score = rs.MaxScore
	}
	if score < 0 {
		score = 0
	}

	return model.ScoreOutput{
		Score:        score,
		RuleSetID:    rs.ID.String(),
		AppliedRules: applied,
	}, nil
}

func applyRule(r model.Rule, input model.ScoreInput) (float64, bool) {
	switch r.Kind {
	case model.RuleKindExactMatch:
		v, ok := input.Metadata[r.Field]
		if !ok {
			return 0, false
		}
		if fmt.Sprintf("%v", v) == fmt.Sprintf("%v", r.Value) {
			return r.Bonus, true
		}
		return 0, false

	case model.RuleKindBoolFlag:
		v, ok := input.Metadata[r.Field]
		if !ok {
			return 0, false
		}
		if b, isBool := v.(bool); isBool && b {
			return r.Bonus, true
		}
		return 0, false

	case model.RuleKindThreshold:
		v, ok := input.Metadata[r.Field]
		if !ok {
			return 0, false
		}
		fv, ok := toFloat(v)
		if !ok {
			return 0, false
		}
		if fv < r.Threshold {
			return r.Bonus, true
		}
		return 0, false

	case model.RuleKindRange:
		v, ok := input.Metadata[r.Field]
		if !ok {
			return 0, false
		}
		fv, ok := toFloat(v)
		if !ok {
			return 0, false
		}
		if fv >= r.Min && fv <= r.Max {
			return r.Bonus, true
		}
		return 0, false

	case model.RuleKindTimeDecay:
		waited := time.Since(input.JoinedAt).Minutes()
		return math.Round(waited*r.Multiplier*100) / 100, true

	case model.RuleKindPenalty:
		v, ok := input.Metadata[r.Field]
		if !ok {
			return 0, false
		}
		if b, isBool := v.(bool); isBool && b {
			return -r.Bonus, true
		}
		return 0, false
	}
	return 0, false
}

func toFloat(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	}
	return 0, false
}
