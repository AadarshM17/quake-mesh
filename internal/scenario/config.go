package scenario

import (
	"errors"
	"fmt"

	"github.com/AadarshM17/quake-mesh/internal/replicate"
)

// normalise fills in the defaults Config documents and rejects a config no
// scenario can run.
func (cfg *Config) normalise() error {
	if cfg.Nodes == 0 {
		cfg.Nodes = 5
	}
	if cfg.Quorum.N == 0 {
		cfg.Quorum = replicate.DefaultConfig
	}
	if cfg.Healthy == 0 {
		cfg.Healthy = len(cfg.Events) / 4
	}
	if cfg.RoundEvery <= 0 {
		cfg.RoundEvery = 50
	}
	if cfg.MaxRounds <= 0 {
		cfg.MaxRounds = 200
	}
	if len(cfg.Events) == 0 {
		return errors.New("scenario: no events")
	}
	if cfg.Healthy > len(cfg.Events) {
		return fmt.Errorf("scenario: %d healthy writes but only %d events", cfg.Healthy, len(cfg.Events))
	}
	for _, r := range cfg.ReadQuorums {
		if r < 1 || r > cfg.Quorum.N {
			return fmt.Errorf("scenario: read quorum %d outside 1..%d", r, cfg.Quorum.N)
		}
	}
	return cfg.checkSplit()
}

// checkSplit accepts no split, or at least two non-empty groups whose sizes
// add up to Nodes.
func (cfg *Config) checkSplit() error {
	if len(cfg.Split) == 0 {
		return nil
	}
	sum := 0
	for _, k := range cfg.Split {
		if k < 1 {
			return fmt.Errorf("scenario: empty partition group in %v", cfg.Split)
		}
		sum += k
	}
	if sum != cfg.Nodes || len(cfg.Split) < 2 {
		return fmt.Errorf("scenario: partition %v must split %d nodes into at least 2 groups", cfg.Split, cfg.Nodes)
	}
	return nil
}
