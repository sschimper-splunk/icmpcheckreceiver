package icmpcheckreceiver

import (
	"time"

	"go.opentelemetry.io/collector/scraper/scraperhelper"
)

const (
	DEFAULT_MAX_CONCURRENT_PINGS = 250
)

type Config struct {
	scraperhelper.ControllerConfig `mapstructure:",squash"`
	Targets                        []Target `mapstructure:"targets"`
	MaxConcurrentPings             int      `mapstructure:"max_concurrent_pings"`
}

type Target struct {
	Target      string         `mapstructure:"target"`
	PingCount   *int           `mapstructure:"ping_count"`
	PingTimeout *time.Duration `mapstructure:"ping_timeout"`
}
