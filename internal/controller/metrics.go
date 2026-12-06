package controller

import (
	"context"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	gatewayv1 "sigs.k8s.io/gateway-api/apis/v1"
)

var heldListenerDesc = prometheus.NewDesc(
	"gateway_auto_listener_held_listener",
	"A listener held off the Gateway because its certificate cannot be issued, by listener and owning route.",
	[]string{"listener", "route"}, nil,
)

// heldListenersCollector reports the Gateway's held listeners when scraped. Reading the
// Gateway rather than counting holds makes every replica report the same set, so a leader
// change leaves the series unchanged.
type heldListenersCollector struct {
	reader  client.Reader
	gateway types.NamespacedName
}

func (c *heldListenersCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- heldListenerDesc
}

func (c *heldListenersCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// An unreadable Gateway reports no series rather than an error: an error fails the
	// whole scrape, every other controller metric with it.
	var gw gatewayv1.Gateway
	if err := c.reader.Get(ctx, c.gateway, &gw); err != nil {
		return
	}
	for key := range gw.Annotations {
		if name, ok := strings.CutPrefix(key, heldAnnotationPrefix); ok {
			ch <- prometheus.MustNewConstMetric(heldListenerDesc, prometheus.GaugeValue, 1,
				name, gw.Annotations[ownerAnnotationPrefix+name])
		}
	}
}
