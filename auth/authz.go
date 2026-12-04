package auth

// RoleAllowed reports whether role equals one of allowed. The comparison is
// exact and case-sensitive, and an empty role is never allowed, so a token
// without a role cannot pass a check by accident.
//
// This is authorization only. It trusts a role that the token's signature
// already vouches for; it never reads a role from the request. For per-object
// checks (does this user own this record?) use the verified identity in the
// handler: a role alone does not authorize a target.
func RoleAllowed(role string, allowed ...string) bool {
	if role == "" {
		return false
	}
	for _, candidate := range allowed {
		if candidate != "" && role == candidate {
			return true
		}
	}
	return false
}

// UserHasRole reports whether the authenticated user holds one of the roles.
func UserHasRole(user *UserInfo, allowed ...string) bool {
	return user != nil && RoleAllowed(user.Role, allowed...)
}
