package auth

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const APIKeyHeader = "x-api-key"

func UnaryInterceptor(resolver TenantResolver) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		tenantID, err := resolveFromContext(ctx, resolver)
		if err != nil {
			return nil, err
		}
		return handler(WithTenantID(ctx, tenantID), req)
	}
}

func StreamInterceptor(resolver TenantResolver) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		tenantID, err := resolveFromContext(ss.Context(), resolver)
		if err != nil {
			return err
		}
		return handler(srv, &wrappedStream{ServerStream: ss, ctx: WithTenantID(ss.Context(), tenantID)})
	}
}

type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedStream) Context() context.Context { return w.ctx }

func resolveFromContext(ctx context.Context, resolver TenantResolver) (int64, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return 0, status.Error(codes.Unauthenticated, "missing metadata")
	}
	keys := md.Get(APIKeyHeader)
	if len(keys) == 0 {
		return 0, status.Error(codes.Unauthenticated, "missing x-api-key metadata header")
	}
	return ResolveGRPC(ctx, resolver, keys[0])
}

// ResolveGRPC resolves apiKey to a tenant ID, logging failures with a masked
// key and returning a gRPC status error suitable for both gRPC and HTTP OTLP.
func ResolveGRPC(ctx context.Context, resolver TenantResolver, apiKey string) (int64, error) {
	tenantID, err := resolver.ResolveTenantID(ctx, apiKey)
	if err != nil {
		slog.WarnContext(ctx, "ingest auth failed", slog.String("apiKey", maskKey(apiKey)), slog.Any("error", err))
		if errors.Is(err, ErrMissingAPIKey) || errors.Is(err, ErrInvalidAPIKey) {
			return 0, status.Error(codes.Unauthenticated, err.Error())
		}
		if errors.Is(err, ErrAuthRateLimited) {
			return 0, status.Error(codes.ResourceExhausted, err.Error())
		}
		// Lookup failures can carry driver/SQL detail; it is logged above,
		// never returned to the client.
		return 0, status.Error(codes.Internal, "authentication unavailable")
	}
	return tenantID, nil
}

func maskKey(apiKey string) string {
	if len(apiKey) <= 8 {
		return "***"
	}
	return apiKey[:4] + "..." + apiKey[len(apiKey)-4:]
}
