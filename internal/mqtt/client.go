package mqtt

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"

	"github.com/metril/rtl-amr/internal/config"
	"github.com/metril/rtl-amr/internal/pipeline"
)

// Client publishes updates to the broker (MQTT v5 via autopaho).
type Client struct {
	cfg      config.MQTT
	meters   []config.Meter
	topics   Topics
	log      *slog.Logger
	guard    *Guard
	onSeed   func(id uint32, total float64)
	in       chan pipeline.Update
	clientID string

	mu     sync.Mutex
	cm     *autopaho.ConnectionManager
	latest map[uint32]pipeline.Update
	gate   *seedGate

	// Timings, fields so tests can shorten them.
	opTimeout  time.Duration // budget for one batch of publishes
	retryDelay time.Duration // first subscribe retry delay, doubled each time
	settle     time.Duration // wait for retained state before publishing
	reconnect  time.Duration
}

// New creates a Client. onSeed is called (from a paho goroutine) with retained totals.
func New(log *slog.Logger, cfg config.MQTT, meters []config.Meter, hostname string, onSeed func(uint32, float64)) *Client {
	return &Client{
		cfg: cfg, meters: meters, log: log, guard: NewGuard(), onSeed: onSeed,
		topics:   Topics{Prefix: cfg.TopicPrefix, Discovery: cfg.DiscoveryPrefix},
		in:       make(chan pipeline.Update, 128),
		clientID: "rtl-amr-" + hostname,
		latest:   map[uint32]pipeline.Update{},
		gate:     newSeedGate(meters),

		opTimeout: 15 * time.Second, retryDelay: time.Second, settle: 2 * time.Second, reconnect: 5 * time.Second,
	}
}

// Submit queues an update without blocking; the oldest queued update is dropped when full.
func (c *Client) Submit(u pipeline.Update) {
	for {
		select {
		case c.in <- u:
			return
		default:
			select {
			case <-c.in:
			default:
			}
		}
	}
}

func tlsConfig(cfg config.MQTT) (*tls.Config, error) {
	tc := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.Host, InsecureSkipVerify: cfg.Insecure} //nolint:gosec // opt-in via MQTT_TLS_INSECURE
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, err
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("MQTT_CA_FILE %s: no certificates found", cfg.CAFile)
		}
		tc.RootCAs = pool
	}
	return tc, nil
}

// Run connects and serves until ctx ends.
func (c *Client) Run(ctx context.Context) error {
	scheme := "mqtt"
	var tc *tls.Config
	if c.cfg.TLS {
		scheme = "tls"
		var err error
		if tc, err = tlsConfig(c.cfg); err != nil {
			return err
		}
	}
	u := &url.URL{Scheme: scheme, Host: net.JoinHostPort(c.cfg.Host, strconv.Itoa(c.cfg.Port))}

	acfg := autopaho.ClientConfig{
		ServerUrls:                    []*url.URL{u},
		TlsCfg:                        tc,
		KeepAlive:                     30,
		CleanStartOnInitialConnection: false,
		SessionExpiryInterval:         0,
		ConnectUsername:               c.cfg.User,
		ConnectPassword:               []byte(c.cfg.Password),
		ReconnectBackoff:              func(int) time.Duration { return c.reconnect },
		WillMessage:                   &paho.WillMessage{Topic: c.topics.Availability(), Payload: []byte("offline"), QoS: 1, Retain: true},
		OnConnectionUp: func(cm *autopaho.ConnectionManager, _ *paho.Connack) {
			c.log.Info("mqtt connected", "broker", u.Host)
			go c.onUp(ctx, cm)
		},
		OnConnectError: func(err error) { c.log.Warn("mqtt connect failed", "err", err) },
		ClientConfig: paho.ClientConfig{
			ClientID:           c.clientID,
			OnPublishReceived:  []func(paho.PublishReceived) (bool, error){c.onMessage},
			OnClientError:      func(err error) { c.log.Warn("mqtt client error", "err", err) },
			OnServerDisconnect: func(d *paho.Disconnect) { c.log.Warn("mqtt server disconnect", "reason", d.ReasonCode) },
		},
	}
	// Outlive ctx so "offline" can still be published before Disconnect below.
	cm, err := autopaho.NewConnection(context.WithoutCancel(ctx), acfg)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.cm = cm
	c.mu.Unlock()

	for {
		select {
		case <-ctx.Done():
			sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = c.publish(sctx, cm, c.topics.Availability(), []byte("offline"), true)
			_ = cm.Disconnect(sctx)
			cancel()
			return nil
		case up := <-c.in:
			c.handle(ctx, cm, up)
		}
	}
}

func (c *Client) publish(ctx context.Context, cm *autopaho.ConnectionManager, topic string, payload []byte, retain bool) error {
	_, err := cm.Publish(ctx, &paho.Publish{Topic: topic, Payload: payload, QoS: 1, Retain: retain})
	return err
}

func (c *Client) handle(ctx context.Context, cm *autopaho.ConnectionManager, u pipeline.Update) {
	if u.Rebased {
		c.guard.Reset(u.Meter.ID, u.Total)
	}
	c.mu.Lock()
	c.latest[u.Meter.ID] = u
	c.mu.Unlock()
	if !c.gate.IsOpen() { // retained state not seeded yet; onUp flushes latest
		return
	}
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := cm.AwaitConnection(pctx); err != nil {
		c.log.Debug("mqtt offline, state kept for next connect", "meter", u.Meter.ID)
		return
	}
	c.publishState(pctx, cm, u)
}

// publishState re-checks the monotonic guard immediately before publishing.
func (c *Client) publishState(ctx context.Context, cm *autopaho.ConnectionManager, u pipeline.Update) {
	if !c.guard.Allow(u.Meter.ID, u.Total) {
		c.log.Warn("publish suppressed: total below retained", "meter", u.Meter.ID, "total", u.Total)
		return
	}
	if err := c.publish(ctx, cm, c.topics.State(u.Meter.ID), StatePayload(u), true); err != nil {
		c.log.Warn("mqtt publish failed", "meter", u.Meter.ID, "err", err)
		return
	}
	c.guard.Observe(u.Meter.ID, u.Total)
}

func (c *Client) subscribeRetry(ctx context.Context, cm *autopaho.ConnectionManager) bool {
	backoff := c.retryDelay
	for attempt := 1; attempt <= 6; attempt++ {
		sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err := cm.Subscribe(sctx, &paho.Subscribe{Subscriptions: []paho.SubscribeOptions{
			{Topic: c.topics.StateWildcard(), QoS: 1},
			{Topic: c.topics.HAStatus(), QoS: 1},
		}})
		cancel()
		if err == nil {
			return true
		}
		c.log.Warn("mqtt subscribe failed, retrying", "attempt", attempt, "err", err, "in", backoff)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}
		backoff *= 2
	}
	return false
}

func (c *Client) onUp(ctx context.Context, cm *autopaho.ConnectionManager) {
	pctx, cancel := context.WithTimeout(ctx, c.opTimeout)
	// Availability and discovery do not depend on the subscription.
	if err := c.publish(pctx, cm, c.topics.Availability(), []byte("online"), true); err != nil {
		c.log.Warn("availability publish failed", "err", err)
	}
	c.publishDiscovery(pctx, cm)
	cancel()

	// Subscribe so retained state seeds the monotonic guard, then give the
	// retained messages a short settle time before opening the publish gate.
	if c.subscribeRetry(ctx, cm) {
		if !c.gate.IsOpen() {
			select {
			case <-c.gate.All():
			case <-time.After(c.settle):
			case <-ctx.Done():
			}
		}
	} else {
		c.log.Error("could not subscribe to retained state; monotonic guard not seeded")
	}
	c.gate.Open()

	// A fresh budget: subscribe retries can outlast the first one.
	pctx, cancel = context.WithTimeout(ctx, c.opTimeout)
	defer cancel()

	c.mu.Lock()
	pending := make([]pipeline.Update, 0, len(c.latest))
	for _, u := range c.latest {
		pending = append(pending, u)
	}
	c.mu.Unlock()
	for _, u := range pending {
		c.publishState(pctx, cm, u)
	}
}

func (c *Client) publishDiscovery(ctx context.Context, cm *autopaho.ConnectionManager) {
	for _, m := range c.meters {
		for _, d := range Discovery(c.topics, m) {
			if err := c.publish(ctx, cm, d.Topic, d.Payload, true); err != nil {
				c.log.Warn("discovery publish failed", "topic", d.Topic, "err", err)
			}
		}
	}
}

func (c *Client) onMessage(pr paho.PublishReceived) (bool, error) {
	p := pr.Packet
	switch {
	case p.Topic == c.topics.HAStatus():
		if string(p.Payload) == "online" {
			c.log.Info("home assistant online, republishing discovery")
			c.mu.Lock()
			cm := c.cm
			c.mu.Unlock()
			if cm != nil {
				go func() {
					ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
					defer cancel()
					c.publishDiscovery(ctx, cm)
				}()
			}
		}
	default:
		if id, ok := c.topics.ParseStateTopic(p.Topic); ok {
			if total, ok := ParseState(p.Payload); ok {
				c.gate.Seen(id)
				if !c.guard.Seed(id, total) {
					return true, nil
				}
				c.log.Info("seeded from retained state", "meter", id, "total", total)
				if c.onSeed != nil {
					c.onSeed(id, total)
				}
			}
		}
	}
	return true, nil
}
