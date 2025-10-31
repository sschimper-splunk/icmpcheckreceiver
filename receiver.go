package icmpcheckreceiver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	probing "github.com/prometheus-community/pro-bing"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pipeline"
	"go.uber.org/zap"
)

const (
	ATTR_PEER_IP         = "net.peer.ip"
	ATTR_PEER_NAME       = "net.peer.name"
	DEFAULT_PING_COUNT   = 3
	DEFAULT_PING_TIMEOUT = 5 * time.Second
)

type packet struct {
	Timestamp time.Time
	*probing.Packet
}

type pingResult struct {
	Target         Target
	Packets        []*packet
	Stats          *probing.Statistics
	StatsTimestamp time.Time
	Err            error
}

type icpmscraper struct {
	logger             *zap.Logger
	targets            []Target
	maxConcurrentPings int
}

func newScraper(logger *zap.Logger, targets []Target, maxConcurrentPings int) (*icpmscraper, error) {
	if maxConcurrentPings <= 0 {
		logger.Warn("Invalid max_concurrent_pings value, using default", zap.Int("configured", maxConcurrentPings), zap.Int("default", DEFAULT_MAX_CONCURRENT_PINGS))
		maxConcurrentPings = DEFAULT_MAX_CONCURRENT_PINGS
	}
	return &icpmscraper{
		logger:             logger,
		targets:            targets,
		maxConcurrentPings: maxConcurrentPings,
	}, nil
}

func (s *icpmscraper) ID() pipeline.Signal {
	return pipeline.SignalMetrics
}

func (s *icpmscraper) Scrape(ctx context.Context) (pmetric.Metrics, error) {
	metrics := pmetric.NewMetrics()
	scopeMetrics := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics()

	rttMetric := scopeMetrics.AppendEmpty()
	rttMetric.SetName("ping.rtt")
	rttMetric.SetUnit("ms")
	rttMetricDataPoints := rttMetric.SetEmptyGauge().DataPoints()

	minRttMetric := scopeMetrics.AppendEmpty()
	minRttMetric.SetName("ping.rtt.min")
	minRttMetric.SetUnit("ms")
	minRttMetricDataPoints := minRttMetric.SetEmptyGauge().DataPoints()

	maxRttMetric := scopeMetrics.AppendEmpty()
	maxRttMetric.SetName("ping.rtt.max")
	maxRttMetric.SetUnit("ms")
	maxRttMetricDataPoints := maxRttMetric.SetEmptyGauge().DataPoints()

	avgRttMetric := scopeMetrics.AppendEmpty()
	avgRttMetric.SetName("ping.rtt.avg")
	avgRttMetric.SetUnit("ms")
	avgRttMetricDataPoints := avgRttMetric.SetEmptyGauge().DataPoints()

	stddevRttMetric := scopeMetrics.AppendEmpty()
	stddevRttMetric.SetName("ping.rtt.stddev")
	stddevRttMetric.SetUnit("ms")
	stddevRttMetricDataPoints := stddevRttMetric.SetEmptyGauge().DataPoints()

	lossRatioMetric := scopeMetrics.AppendEmpty()
	lossRatioMetric.SetName("ping.loss.ratio")
	lossRatioMetricDataPoints := lossRatioMetric.SetEmptyGauge().DataPoints()

	resultsCh := make(chan *pingResult, len(s.targets))
	sem := make(chan struct{}, s.maxConcurrentPings)
	var wg sync.WaitGroup

loop:
	for _, target := range s.targets {
		select {
		case <-ctx.Done():
			s.logger.Warn("scrape cancelled", zap.Error(ctx.Err()))
			break loop
		default:
		}

		wg.Add(1)
		sem <- struct{}{} // acquire slot

		go func(t Target) {
			defer wg.Done()
			defer func() { <-sem }() // release slot

			res, err := ping(t)
			if err != nil {
				res = &pingResult{Target: t, Err: err}
			}
			resultsCh <- res
		}(target)
	}

	wg.Wait()
	close(resultsCh)

	for res := range resultsCh {
		if res.Err != nil {
			var dnsErr *net.DNSError
			if errors.As(res.Err, &dnsErr) {
				s.logger.Warn("skipping target", zap.Error(dnsErr))
				continue
			}
			s.logger.Error("ping failed", zap.String("target", res.Target.Target), zap.Error(res.Err))
			continue
		}

		for _, pkt := range res.Packets {
			appendPacketDataPoint(rttMetricDataPoints, float64(pkt.Rtt.Nanoseconds())/1e6, pkt, res.Stats)
		}

		appendStatsDataPoint(lossRatioMetricDataPoints, res.Stats.PacketLoss/100., res)
		appendStatsDataPoint(minRttMetricDataPoints, float64(res.Stats.MinRtt)/1e6, res)
		appendStatsDataPoint(maxRttMetricDataPoints, float64(res.Stats.MaxRtt)/1e6, res)
		appendStatsDataPoint(avgRttMetricDataPoints, float64(res.Stats.AvgRtt)/1e6, res)
		appendStatsDataPoint(stddevRttMetricDataPoints, float64(res.Stats.StdDevRtt)/1e6, res)
	}

	return metrics, nil
}

func appendPacketDataPoint(metricDataPoints pmetric.NumberDataPointSlice, value float64, pkt *packet, stats *probing.Statistics) {
	dp := metricDataPoints.AppendEmpty()
	dp.SetDoubleValue(value)
	dp.SetTimestamp(pcommon.NewTimestampFromTime(pkt.Timestamp))
	dp.Attributes().PutStr(ATTR_PEER_IP, pkt.Addr)
	dp.Attributes().PutStr(ATTR_PEER_NAME, stats.Addr)
}

func appendStatsDataPoint(metricDataPoints pmetric.NumberDataPointSlice, value float64, pingRes *pingResult) {
	dp := metricDataPoints.AppendEmpty()
	dp.SetDoubleValue(value)
	dp.SetTimestamp(pcommon.NewTimestampFromTime(pingRes.StatsTimestamp))
	dp.Attributes().PutStr(ATTR_PEER_IP, pingRes.Stats.IPAddr.IP.String())
	dp.Attributes().PutStr(ATTR_PEER_NAME, pingRes.Stats.Addr)
}

func ping(target Target) (*pingResult, error) {
	pinger, err := probing.NewPinger(target.Target)
	if err != nil {
		return &pingResult{}, fmt.Errorf("failed to create pinger: %w", err)
	}

	res := &pingResult{}

	pinger.OnRecv = func(pkt *probing.Packet) {
		res.Packets = append(
			res.Packets,
			&packet{
				Timestamp: time.Now(),
				Packet:    pkt,
			},
		)
	}

	if target.PingCount != nil {
		pinger.Count = *target.PingCount
	} else {
		pinger.Count = DEFAULT_PING_COUNT
	}

	if target.PingTimeout != nil {
		pinger.Timeout = *target.PingTimeout
	} else {
		pinger.Timeout = DEFAULT_PING_TIMEOUT
	}

	if err := pinger.Run(); err != nil {
		return nil, fmt.Errorf("failed to run pinger: %w", err)
	}

	res.Stats = pinger.Statistics()
	res.StatsTimestamp = time.Now()

	return res, nil
}
