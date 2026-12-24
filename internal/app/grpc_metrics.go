package app

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/optikklabs/ingest/internal/infra/metrics"
)

func observeGRPC(fullMethod string, fn func() error) error {
	metrics.GRPCStarted.WithLabelValues(fullMethod).Inc()
	metrics.GRPCInFlight.WithLabelValues(fullMethod).Inc()
	defer metrics.GRPCInFlight.WithLabelValues(fullMethod).Dec()
	start := time.Now()
	err := fn()
	metrics.GRPCHandled.WithLabelValues(fullMethod, status.Code(err).String()).Inc()
	metrics.GRPCDuration.WithLabelValues(fullMethod).Observe(time.Since(start).Seconds())
	return err
}

func grpcMetricsUnary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		err = observeGRPC(info.FullMethod, func() error {
			var callErr error
			resp, callErr = handler(ctx, req)
			return callErr
		})
		return resp, err
	}
}

func grpcMetricsStream() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return observeGRPC(info.FullMethod, func() error { return handler(srv, ss) })
	}
}
