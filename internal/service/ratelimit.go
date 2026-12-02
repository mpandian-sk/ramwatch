package service

import (
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Default limits permit brief client bursts while keeping sustained traffic bounded.
const defaultRequestsPerSecond = 5.0
const defaultRequestBurst = 20

type tokenBucket struct {
	tokens float64
	last   time.Time
}

type ipRateLimiter struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	buckets map[string]tokenBucket
	limited atomic.Uint64
}

func newIPRateLimiter(rate float64, burst int) *ipRateLimiter {
	if rate <= 0 {
		rate = defaultRequestsPerSecond
	}
	if burst <= 0 {
		burst = defaultRequestBurst
	}
	return &ipRateLimiter{rate: rate, burst: float64(burst), buckets: make(map[string]tokenBucket)}
}

func (l *ipRateLimiter) allow(ip string, now time.Time) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	bucket, ok := l.buckets[ip]
	if !ok {
		if len(l.buckets) >= 10000 {
			l.prune(now)
		}
		bucket = tokenBucket{tokens: l.burst, last: now}
	}
	if elapsed := now.Sub(bucket.last).Seconds(); elapsed > 0 {
		bucket.tokens = math.Min(l.burst, bucket.tokens+elapsed*l.rate)
	}
	bucket.last = now
	if bucket.tokens >= 1 {
		bucket.tokens--
		l.buckets[ip] = bucket
		return true, 0
	}
	l.buckets[ip] = bucket
	l.limited.Add(1)
	return false, time.Duration(math.Ceil((1 - bucket.tokens) / l.rate * float64(time.Second)))
}

func (l *ipRateLimiter) prune(now time.Time) {
	cutoff := now.Add(-10 * time.Minute)
	for ip, bucket := range l.buckets {
		if bucket.last.Before(cutoff) {
			delete(l.buckets, ip)
		}
	}
	if len(l.buckets) < 10000 {
		return
	}
	var oldestIP string
	var oldest time.Time
	for ip, bucket := range l.buckets {
		if oldestIP == "" || bucket.last.Before(oldest) {
			oldestIP, oldest = ip, bucket.last
		}
	}
	delete(l.buckets, oldestIP)
}

func clientIP(remoteAddr string) string {
	ip, _, err := net.SplitHostPort(remoteAddr)
	if err == nil {
		return ip
	}
	return strings.Trim(remoteAddr, "[]")
}
