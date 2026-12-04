package graph

import (
	"context"
	"strconv"

	"github.com/thanhbvha/go-common/v2/auth"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
	"github.com/thanhbvha/go-common/v2/xerrors"
)

// callerID returns the verified caller's user ID. The auth middleware stores
// *auth.UserInfo only after validating the token's signature, issuer, audience
// and expiry, so this is the only trusted source of identity: never take a user
// ID from a query argument.
func callerID(ctx context.Context) (int, error) {
	value, _ := ctxkey.GetUserInfo(ctx)
	info, ok := value.(*auth.UserInfo)
	if !ok || info == nil {
		return 0, xerrors.New("UNAUTHENTICATED", "Authentication required", 401)
	}
	id, err := strconv.Atoi(info.ID)
	if err != nil || id < 1 {
		return 0, xerrors.New("UNAUTHENTICATED", "Authentication required", 401)
	}
	return id, nil
}
