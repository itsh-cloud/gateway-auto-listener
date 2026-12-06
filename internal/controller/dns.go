package controller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

const (
	dnsAnswerTTL = 5 * time.Minute
	// A failed lookup decides nothing, so it is retried less often than an answer is.
	dnsFailureTTL        = 30 * time.Minute
	dnsLookupTimeout     = 5 * time.Second
	dnsConcurrentLookups = 4
	dnsShownAddresses    = 8
)

// HostResolver resolves a hostname to its addresses. *net.Resolver satisfies it.
type HostResolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

type dnsVerdict int

const (
	dnsUnknown   dnsVerdict = iota // the lookup failed, or the Gateway publishes no address
	dnsGateway                     // at least one address is the Gateway's
	dnsElsewhere                   // the name does not exist, or none of its addresses is the Gateway's
)

// dnsAnswer is one completed lookup. No addresses and no error means the name does not exist.
type dnsAnswer struct {
	addrs []net.IP
	err   error
	at    time.Time
}

func (a dnsAnswer) verdict(gateway []net.IP) dnsVerdict {
	if a.err != nil || len(gateway) == 0 {
		return dnsUnknown
	}
	for _, ip := range a.addrs {
		for _, g := range gateway {
			if ip.Equal(g) {
				return dnsGateway
			}
		}
	}
	return dnsElsewhere
}

func (a dnsAnswer) expired(now time.Time) bool {
	ttl := dnsAnswerTTL
	if a.err != nil {
		ttl = dnsFailureTTL
	}
	return now.Sub(a.at) >= ttl
}

// String lists the addresses for an event, at most dnsShownAddresses of them: an event
// note is capped at 1 KiB and the name server is the tenant's.
func (a dnsAnswer) String() string {
	if len(a.addrs) == 0 {
		return "no address"
	}
	shown := a.addrs
	if len(shown) > dnsShownAddresses {
		shown = shown[:dnsShownAddresses]
	}
	out := make([]string, len(shown))
	for i, ip := range shown {
		out[i] = ip.String()
	}
	s := strings.Join(out, ", ")
	if more := len(a.addrs) - len(shown); more > 0 {
		s += fmt.Sprintf(" and %d more", more)
	}
	return s
}

// dnsCache resolves hostnames off the reconcile worker. The controller has one worker and
// a tenant controls the name servers a lookup waits on, so a reconcile only reads the
// cache: a miss starts a lookup in the background, and a later reconcile (at the latest
// the periodic recheck) reads its answer.
type dnsCache struct {
	resolver HostResolver
	now      func() time.Time

	mu        sync.Mutex
	entries   map[string]*dnsEntry
	lastSweep time.Time
	slots     chan struct{}
	inflight  sync.WaitGroup
}

type dnsEntry struct {
	answer    dnsAnswer
	resolved  bool
	resolving bool
	read      bool
}

func newDNSCache(resolver HostResolver, now func() time.Time) *dnsCache {
	return &dnsCache{
		resolver: resolver,
		now:      now,
		entries:  make(map[string]*dnsEntry),
		slots:    make(chan struct{}, dnsConcurrentLookups),
	}
}

// get returns the latest answer for hostname and starts a lookup when there is none or it
// has expired. ok is false until a lookup has completed. first is true the first time an
// answer is returned, so a caller can report each answer once.
func (c *dnsCache) get(hostname string) (answer dnsAnswer, ok, first bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.sweep(now)
	e := c.entries[hostname]
	if e == nil {
		e = &dnsEntry{}
		c.entries[hostname] = e
	}
	if !e.resolving && (!e.resolved || e.answer.expired(now)) {
		c.start(hostname, e)
	}
	if !e.resolved {
		return dnsAnswer{}, false, false
	}
	first = !e.read
	e.read = true
	return e.answer, true, first
}

// start runs a lookup for hostname unless every slot is busy, in which case a later get
// tries again. The caller holds c.mu.
func (c *dnsCache) start(hostname string, e *dnsEntry) {
	select {
	case c.slots <- struct{}{}:
	default:
		return
	}
	e.resolving = true
	c.inflight.Add(1)
	go func() {
		defer c.inflight.Done()
		answer := c.lookup(hostname)
		<-c.slots
		c.mu.Lock()
		e.answer, e.resolved, e.resolving, e.read = answer, true, false, false
		c.mu.Unlock()
	}()
}

func (c *dnsCache) lookup(hostname string) dnsAnswer {
	ctx, cancel := context.WithTimeout(context.Background(), dnsLookupTimeout)
	defer cancel()
	// The trailing dot skips the pod's search domains.
	addrs, err := c.resolver.LookupIPAddr(ctx, hostname+".")
	answer := dnsAnswer{at: c.now()}
	var dnsErr *net.DNSError
	switch {
	case err == nil:
		for _, a := range addrs {
			answer.addrs = append(answer.addrs, a.IP)
		}
	case errors.As(err, &dnsErr) && dnsErr.IsNotFound:
	default:
		answer.err = err
	}
	return answer
}

// sweep drops the answers for hostnames nobody asked about for a while. An entry that is
// still asked for is refreshed when it expires, so its answer stays younger than this.
func (c *dnsCache) sweep(now time.Time) {
	if now.Sub(c.lastSweep) < dnsAnswerTTL {
		return
	}
	c.lastSweep = now
	for hostname, e := range c.entries {
		if !e.resolving && now.Sub(e.answer.at) > 2*dnsFailureTTL {
			delete(c.entries, hostname)
		}
	}
}

// wait blocks until the running lookups are done. Tests use it.
func (c *dnsCache) wait() {
	c.inflight.Wait()
}
