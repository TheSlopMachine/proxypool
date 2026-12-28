package proxypool

import "time"

// Config controls scheduler cadence, queue thresholds, and verification limits.
type Config struct {
	MinLimit         int
	InitialLimit     int
	MaxLimit         int
	LowWater         int
	HighWater        int
	LivenessInterval time.Duration
	IngestInterval   time.Duration
	StatsInterval    time.Duration
	SoftBanBase      time.Duration
	SoftBanMax       time.Duration
	NetProbeInterval time.Duration
	NetDegradedRTT   time.Duration
	SourceGCAge      time.Duration
	// RequireTimeout is the default overall deadline of one Require call.
	RequireTimeout time.Duration
	// DemandTTL is how long a country demand stays registered after its last use.
	DemandTTL time.Duration
	// MaxDemands caps the number of distinct registered demands.
	MaxDemands int
	// CountryTarget is the default number of alive proxies the pool keeps for a demanded country set.
	CountryTarget int
	// ReplenishTTL is how long a country target is maintained after the last Require call for it.
	ReplenishTTL time.Duration
	// MaxCandidates caps how many unchecked URLs the candidate queue may hold.
	MaxCandidates int
}

// DefaultConfig returns the scheduler defaults defined by the rollout plan.
func DefaultConfig() Config {
	return Config{
		MinLimit:         10,
		InitialLimit:     50,
		MaxLimit:         500,
		LowWater:         20,
		HighWater:        100,
		LivenessInterval: 3 * time.Minute,
		IngestInterval:   10 * time.Minute,
		StatsInterval:    30 * time.Second,
		SoftBanBase:      5 * time.Minute,
		SoftBanMax:       6 * time.Hour,
		NetProbeInterval: 5 * time.Second,
		NetDegradedRTT:   1500 * time.Millisecond,
		SourceGCAge:      168 * time.Hour,
		RequireTimeout:   60 * time.Second,
		DemandTTL:        5 * time.Minute,
		MaxDemands:       32,
		CountryTarget:    10,
		ReplenishTTL:     30 * time.Minute,
		MaxCandidates:    10000,
	}
}

// Resolve fills non-positive fields from DefaultConfig without mutating the receiver.
func (c Config) Resolve() Config {
	def := DefaultConfig()
	if c.MinLimit <= 0 {
		c.MinLimit = def.MinLimit
	}
	if c.InitialLimit <= 0 {
		c.InitialLimit = def.InitialLimit
	}
	if c.MaxLimit <= 0 {
		c.MaxLimit = def.MaxLimit
	}
	if c.LowWater <= 0 {
		c.LowWater = def.LowWater
	}
	if c.HighWater <= 0 {
		c.HighWater = def.HighWater
	}
	if c.LivenessInterval <= 0 {
		c.LivenessInterval = def.LivenessInterval
	}
	if c.IngestInterval <= 0 {
		c.IngestInterval = def.IngestInterval
	}
	if c.StatsInterval <= 0 {
		c.StatsInterval = def.StatsInterval
	}
	if c.SoftBanBase <= 0 {
		c.SoftBanBase = def.SoftBanBase
	}
	if c.SoftBanMax <= 0 {
		c.SoftBanMax = def.SoftBanMax
	}
	if c.NetProbeInterval <= 0 {
		c.NetProbeInterval = def.NetProbeInterval
	}
	if c.NetDegradedRTT <= 0 {
		c.NetDegradedRTT = def.NetDegradedRTT
	}
	if c.SourceGCAge <= 0 {
		c.SourceGCAge = def.SourceGCAge
	}
	if c.RequireTimeout <= 0 {
		c.RequireTimeout = def.RequireTimeout
	}
	if c.DemandTTL <= 0 {
		c.DemandTTL = def.DemandTTL
	}
	if c.MaxDemands <= 0 {
		c.MaxDemands = def.MaxDemands
	}
	if c.CountryTarget <= 0 {
		c.CountryTarget = def.CountryTarget
	}
	if c.ReplenishTTL <= 0 {
		c.ReplenishTTL = def.ReplenishTTL
	}
	if c.MaxCandidates <= 0 {
		c.MaxCandidates = def.MaxCandidates
	}
	if c.ReplenishTTL < c.DemandTTL {
		c.ReplenishTTL = c.DemandTTL
	}
	if c.MinLimit > c.InitialLimit {
		c.InitialLimit = c.MinLimit
	}
	if c.InitialLimit > c.MaxLimit {
		c.MaxLimit = c.InitialLimit
	}
	return c
}
