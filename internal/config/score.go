package config

import "github.com/redhat-data-and-ai/inorbit/internal/score"

// ScoreConfig overrides Health Score v2. Omit a field to keep the built-in
// default. Only FAILED checks deduct. Passed checks contribute 0.
type ScoreConfig struct {
	TrustedThreshold            *float64 `json:"trusted_threshold,omitempty"`
	CautionThreshold            *float64 `json:"caution_threshold,omitempty"`
	WeightFreshness             *float64 `json:"weight_freshness,omitempty"`
	WeightAccuracy              *float64 `json:"weight_accuracy,omitempty"`
	WeightConsistency           *float64 `json:"weight_consistency,omitempty"`
	WeightCompleteness          *float64 `json:"weight_completeness,omitempty"`
	WeightValidity              *float64 `json:"weight_validity,omitempty"`
	WeightUniqueness            *float64 `json:"weight_uniqueness,omitempty"`
	CoverageCapLow              *float64 `json:"coverage_cap_low,omitempty"`
	CoverageCapMedium           *float64 `json:"coverage_cap_medium,omitempty"`
	CoverageCapNoFreshness      *float64 `json:"coverage_cap_no_freshness,omitempty"`
	CoverageCapLowDimensions    *int     `json:"coverage_cap_low_dimensions,omitempty"`
	CoverageCapMediumDimensions *int     `json:"coverage_cap_medium_dimensions,omitempty"`
	TimeDecaySLACriticalHours   *float64 `json:"time_decay_critical_hours,omitempty"`
	TimeDecaySLAHighHours       *float64 `json:"time_decay_high_hours,omitempty"`
	TimeDecaySLAMediumHours     *float64 `json:"time_decay_medium_hours,omitempty"`
	DecayCritical               *float64 `json:"decay_critical,omitempty"`
	DecayCritical2x             *float64 `json:"decay_critical_2x,omitempty"`
	DecayHigh                   *float64 `json:"decay_high,omitempty"`
	DecayHigh2x                 *float64 `json:"decay_high_2x,omitempty"`
	DecayMedium                 *float64 `json:"decay_medium,omitempty"`
	DecayMedium2x               *float64 `json:"decay_medium_2x,omitempty"`
	PointsCritical              *float64 `json:"points_critical,omitempty"`
	PointsHigh                  *float64 `json:"points_high,omitempty"`
	PointsMedium                *float64 `json:"points_medium,omitempty"`
	PointsLow                   *float64 `json:"points_low,omitempty"`
	CDEMultiplier               *float64 `json:"cde_multiplier,omitempty"`
}

// Apply copies set fields onto base. Unset fields stay at base.
func (s ScoreConfig) Apply(base score.Config) score.Config {
	setF(&base.TrustedThreshold, s.TrustedThreshold)
	setF(&base.CautionThreshold, s.CautionThreshold)
	setF(&base.WeightFreshness, s.WeightFreshness)
	setF(&base.WeightAccuracy, s.WeightAccuracy)
	setF(&base.WeightConsistency, s.WeightConsistency)
	setF(&base.WeightCompleteness, s.WeightCompleteness)
	setF(&base.WeightValidity, s.WeightValidity)
	setF(&base.WeightUniqueness, s.WeightUniqueness)
	setF(&base.CoverageCapLow, s.CoverageCapLow)
	setF(&base.CoverageCapMedium, s.CoverageCapMedium)
	setF(&base.CoverageCapNoFreshness, s.CoverageCapNoFreshness)
	setI(&base.CoverageCapLowDimensions, s.CoverageCapLowDimensions)
	setI(&base.CoverageCapMediumDimensions, s.CoverageCapMediumDimensions)
	setF(&base.TimeDecaySLACriticalHours, s.TimeDecaySLACriticalHours)
	setF(&base.TimeDecaySLAHighHours, s.TimeDecaySLAHighHours)
	setF(&base.TimeDecaySLAMediumHours, s.TimeDecaySLAMediumHours)
	setF(&base.DecayCritical, s.DecayCritical)
	setF(&base.DecayCritical2x, s.DecayCritical2x)
	setF(&base.DecayHigh, s.DecayHigh)
	setF(&base.DecayHigh2x, s.DecayHigh2x)
	setF(&base.DecayMedium, s.DecayMedium)
	setF(&base.DecayMedium2x, s.DecayMedium2x)
	setF(&base.PointsCritical, s.PointsCritical)
	setF(&base.PointsHigh, s.PointsHigh)
	setF(&base.PointsMedium, s.PointsMedium)
	setF(&base.PointsLow, s.PointsLow)
	setF(&base.CDEMultiplier, s.CDEMultiplier)
	return base
}

func setF(dst *float64, src *float64) {
	if src != nil {
		*dst = *src
	}
}

func setI(dst *int, src *int) {
	if src != nil {
		*dst = *src
	}
}
