package rpcx

import (
	"context"
	"errors"
	"log/slog"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/omoleen/trellis/apperr"
)

// ToConnectError maps a domain error onto a Connect error (core §4.2). Errors
// that are already Connect errors pass through.
func ToConnectError(ctx context.Context, logger *slog.Logger, err error) error {
	if err == nil {
		return nil
	}
	var ce *connect.Error
	if errors.As(err, &ce) && !ce.IsRemote() {
		return err // built by the platform (Guard, a stream bound) or the library
	}
	switch {
	case errors.Is(err, apperr.ErrInvalidInput):
		e := connect.NewError(connect.CodeInvalidArgument, apperr.SafeMessage(err, "invalid argument"))
		if fields := apperr.Violations(err); len(fields) > 0 {
			br := &errdetails.BadRequest{}
			for _, f := range fields {
				br.FieldViolations = append(br.FieldViolations,
					&errdetails.BadRequest_FieldViolation{Field: f.Field, Description: f.Description})
			}
			if detail, detailErr := connectproto.NewErrorDetail(br); detailErr == nil {
				e = e.WithDetail(detail)
			}
		}
		return e
	case errors.Is(err, apperr.ErrUnauthenticated):
		return connect.NewError(connect.CodeUnauthenticated, "unauthenticated")
	case errors.Is(err, apperr.ErrForbidden):
		return connect.NewError(connect.CodePermissionDenied, "permission denied")
	case errors.Is(err, apperr.ErrNotFound):
		return connect.NewError(connect.CodeNotFound, apperr.SafeMessage(err, "not found"))
	case errors.Is(err, apperr.ErrConflict) && apperr.IsRetryable(err):
		return connect.NewError(connect.CodeAborted, apperr.SafeMessage(err, "changed or in progress; retry"))
	case errors.Is(err, apperr.ErrConflict):
		return connect.NewError(connect.CodeFailedPrecondition, apperr.SafeMessage(err, "conflict"))
	case errors.Is(err, apperr.ErrUnavailable):
		return connect.NewError(connect.CodeUnavailable, "unavailable")
	case errors.Is(err, apperr.ErrRateLimited):
		return connect.NewError(connect.CodeResourceExhausted, "rate limit exceeded")
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, "canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, "deadline exceeded")
	default:
		logger.ErrorContext(ctx, "unhandled error in rpc transport", "err", err)
		return connect.NewError(connect.CodeInternal, "internal error")
	}
}

// ToDomainError maps a downstream Connect error onto a domain kind. Downstream
// messages are internal: they go into Cause, never into the safe Message.
func ToDomainError(err error) error {
	var ce *connect.Error
	if err == nil || !errors.As(err, &ce) {
		return err
	}
	switch ce.Code() {
	case connect.CodeInvalidArgument:
		return &apperr.Error{Kind: apperr.ErrInvalidInput, Cause: err}
	case connect.CodePermissionDenied:
		return &apperr.Error{Kind: apperr.ErrForbidden, Cause: err}
	case connect.CodeNotFound:
		return &apperr.Error{Kind: apperr.ErrNotFound, Cause: err}
	case connect.CodeFailedPrecondition, connect.CodeAlreadyExists:
		return &apperr.Error{Kind: apperr.ErrConflict, Cause: err}
	case connect.CodeAborted:
		return &apperr.Error{Kind: apperr.ErrConflict, Retryable: true, Cause: err}
	case connect.CodeUnavailable, connect.CodeResourceExhausted:
		return apperr.Unavailable("", err)
	case connect.CodeDeadlineExceeded:
		return apperr.Unavailable("", errors.Join(err, context.DeadlineExceeded))
	default:
		// Includes Unauthenticated: our own service credentials failed, an internal error.
		return err
	}
}
